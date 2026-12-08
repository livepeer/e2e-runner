package e2escope

import (
	"encoding/json"
	"math/big"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/stretchr/testify/require"
)

const ticketTestWeiPerUSD = 1_000_000_000_000_000

func ticketRunnerPrice(wei int64, unit string) priceInfo {
	usd := big.NewRat(wei, ticketTestWeiPerUSD).FloatString(15)
	return priceInfo{Price: json.Number(usd), Currency: "usd", Unit: unit}
}

type quotedTicket struct {
	face, odds *big.Int
	commitment common.Hash
	expiry     uint64
}

func readQuotedTicket(t *testing.T, challenge paymentChallenge) quotedTicket {
	t.Helper()
	params := wireBytes(t, decode64(t, challenge.PaymentParams), 2)
	hash := wireBytes(t, params, 4)
	require.Len(t, hash, 32)
	expiry := new(big.Int).SetBytes(wireBytes(t, params, 6))
	require.True(t, expiry.IsUint64())
	require.Positive(t, expiry.Uint64())
	return quotedTicket{
		face: new(big.Int).SetBytes(wireBytes(t, params, 2)), odds: new(big.Int).SetBytes(wireBytes(t, params, 3)),
		commitment: common.BytesToHash(hash), expiry: expiry.Uint64(),
	}
}

func (q quotedTicket) ev() *big.Rat {
	maxOdds := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	return new(big.Rat).SetFrac(new(big.Int).Mul(q.face, q.odds), maxOdds)
}

func ticketChallengeResponse(t *testing.T, j *paymentJob, payer common.Address, waitFunding bool) (status int, body []byte) {
	t.Helper()
	eventually(t, func() bool {
		status, body = httpJSON(t, http.MethodPost, j.target(), nil, map[string]string{"Livepeer-Payer-Address": payer.Hex()})
		if status == http.StatusBadGateway && strings.Contains(string(body), "payment challenge unavailable") {
			return false
		}
		return !(waitFunding && status == http.StatusBadRequest && strings.Contains(string(body), "payer funds unavailable"))
	}, envDuration(t, "E2E_ACCOUNTING_TIMEOUT", "20s"), 250*time.Millisecond, "wait for the orchestrator's chain observation after funding or round initialization")
	return status, body
}

func obtainNodeTicketChallenge(t *testing.T, j *paymentJob, payer common.Address) {
	t.Helper()
	status, body := ticketChallengeResponse(t, j, payer, true)
	j.acceptChallenge(t, status, body)
}

func TestOnchainNodeTicketSizing(t *testing.T) {
	t.Setenv("E2E_WEI_PER_USD", strconv.FormatInt(ticketTestWeiPerUSD, 10))
	const baseline = 2_400_000_000_000_000
	const batchLimit = 20_000_000_000_000
	c := preflightChain(t)
	f := setupPaid(t, c, "node", "node", sameWallet, "", "", nil, paidSetupOptions{
		orchestrator: orchestratorOptions{extra: map[string]any{"TicketFaceValue": strconv.FormatInt(baseline, 10)}},
	})
	c.waitUnlockedRound(t, f.payer)
	t.Run("fixed_and_metered_quotes", func(t *testing.T) {
		const rate = 100_000_000_000
		for _, tc := range []struct {
			name, unit, mode     string
			price, fee, ticketEV int64
			count                int
		}{
			{"one_fixed_ticket", "fixed", "single-shot", 1e12, 1e12, 1e12, 1},
			{"split_fixed_quote", "fixed", "single-shot", 7e12, 7e12, 0, 3},
			{"exact_batch_limit", "fixed", "single-shot", batchLimit, batchLimit, 0, 8},
			{"metered_opening", "hour", "persistent", rate * 3600, rate * 10, rate * 3, 4},
		} {
			t.Run(tc.name, func(t *testing.T) {
				j := f.jobWithPrice(t, tc.mode, ticketRunnerPrice(tc.price, tc.unit))
				obtainNodeTicketChallenge(t, j, f.payer.address)
				q := readQuotedTicket(t, j.challenge)
				ev := q.ev()
				if tc.fee < batchLimit {
					require.Equal(t, big.NewInt(baseline), q.face)
				}
				require.LessOrEqual(t, ev.Cmp(big.NewRat(3e12, 1)), 0, "per-ticket EV ceiling")
				if tc.ticketEV > 0 {
					target := big.NewRat(tc.ticketEV, 1)
					require.GreaterOrEqual(t, ev.Cmp(target), 0)
					require.Negative(t, new(big.Rat).Sub(ev, target).Cmp(big.NewRat(1, 1)), "one-wei EV tolerance")
				}
				j.signWhenReady(t, nil)
				count := ticketCount(t, j.payment)
				require.Equal(t, tc.count, count)
				require.GreaterOrEqual(t, new(big.Rat).Mul(ev, big.NewRat(int64(count), 1)).Cmp(big.NewRat(tc.fee, 1)), 0)
				require.Negative(t, new(big.Rat).Mul(ev, big.NewRat(int64(count-1), 1)).Cmp(big.NewRat(tc.fee, 1)), "batch should contain the minimum number of tickets at the quoted odds")
				if tc.fee == batchLimit {
					require.Zero(t, new(big.Rat).Mul(ev, big.NewRat(int64(count), 1)).Cmp(big.NewRat(batchLimit, 1)))
				}
				session := j.submit(t)
				if tc.unit == "hour" {
					defer stopPaidSession(t, f.orch, j.route, session.SessionID)
					balance, ok := new(big.Rat).SetString(stateObject(t, j.payment)["Balance"].(string))
					require.True(t, ok)
					require.GreaterOrEqual(t, balance.Cmp(big.NewRat(2*rate, 1)), 0, "unused opening credit is carried")
					time.Sleep(2200 * time.Millisecond)
					j.sign(t, nil)
					require.Equal(t, 1, ticketCount(t, j.payment), "top-up uses the carried opening credit")
					requireJSONStatus(t, http.MethodPost, j.target()+"/"+session.SessionID+"/payment", nil, j.headers(), http.StatusOK, nil)
					requireStatus(t, http.MethodPost, session.AppURL, nil, http.StatusOK)
				}
			})
		}
	})
	t.Run("quote_rejects_over_limit_and_unfunded_payers", func(t *testing.T) {
		over := f.jobWithPrice(t, "single-shot", ticketRunnerPrice(batchLimit+1, "fixed"))
		status, body := ticketChallengeResponse(t, over, f.payer.address, false)
		require.Equal(t, http.StatusBadRequest, status, string(body))
		require.Contains(t, string(body), "ticket EV and funding limits")
		require.NotContains(t, string(body), "payment_params")
		cheap := f.jobWithPrice(t, "single-shot", ticketRunnerPrice(1e12, "fixed"))
		payer := c.newAccount(t, true)
		status, body = ticketChallengeResponse(t, cheap, payer.address, false)
		require.Equal(t, http.StatusBadRequest, status, string(body))
		require.Contains(t, string(body), "payer funds unavailable")
		require.NotContains(t, string(body), "payment_params")
		reserve := big.NewInt(5e12)
		pool := c.call(t, "bondingManager", c.bonding, "getTranscoderPoolSize")[0].(*big.Int)
		c.fundPayer(t, payer, big.NewInt(9e12), new(big.Int).Mul(reserve, pool))
		obtainNodeTicketChallenge(t, cheap, payer.address)
		require.Equal(t, reserve, readQuotedTicket(t, cheap.challenge).face, "reserve caps the funded quote")
	})
}

func TestOnchainNodeTicketCommitment(t *testing.T) {
	t.Setenv("E2E_WEI_PER_USD", strconv.FormatInt(ticketTestWeiPerUSD, 10))
	const price = 1_000_000_000_000_000
	t.Setenv("E2E_SIGNER_MAX_FIXED_USD", "10")
	t.Setenv("E2E_SIGNER_MAX_TICKET_EV", "3000000000000000")
	t.Setenv("E2E_SIGNER_MAX_BATCH_EV", "20000000000000000")
	c := preflightChain(t)
	c.requireFinality(t)
	// A payout one wei above the fixed fee gives near-certain winning odds
	// and covers redemption gas on the test chain.
	f := setupPaid(t, c, "node", "node", splitWallet, "", "", nil, paidSetupOptions{
		orchestrator: orchestratorOptions{extra: map[string]any{
			"TicketFaceValue": strconv.FormatInt(price+1, 10), "MaxTicketEV": "3000000000000000", "MaxBatchEV": "20000000000000000",
		}},
	})
	c.waitUnlockedRound(t, f.payer)
	t.Run("refresh_preserves_old_terms_and_settlement", func(t *testing.T) {
		j := f.jobWithPrice(t, "single-shot", ticketRunnerPrice(price, "fixed"))
		other := f.jobWithPrice(t, "single-shot", ticketRunnerPrice(price, "fixed"))
		obtainNodeTicketChallenge(t, j, f.payer.address)
		obtainNodeTicketChallenge(t, other, f.payer.address)
		j.signWhenReady(t, nil)
		other.signWhenReady(t, nil)
		q := readQuotedTicket(t, j.challenge)
		before := payerEscrow(t, f)
		mismatched := other.headers()
		mismatched["Livepeer-Payment"] = j.payment.Payment
		require.Contains(t, string(f.rejectAdmission(t, other, mismatched)), "invalid payment")
		require.Nil(t, observedWinning(t, f.orch, f.payer.address), "rejected payment must not persist a winner")
		var fresh paymentChallenge
		requireJSONStatus(t, http.MethodPost, f.orch.httpBase+"/refresh-payment", map[string]string{
			"sender": f.payer.address.Hex(), "manifest_id": j.challenge.ManifestID,
		}, nil, http.StatusOK, &fresh)
		require.Equal(t, j.challenge.ManifestID, fresh.ManifestID)
		require.NotEqual(t, q.commitment, readQuotedTicket(t, fresh).commitment)
		j.submit(t) // Still using the original signed terms.
		require.Equal(t, before, payerEscrow(t, f), "no escrow debit before the challenge expires")
		ticket := observedWinning(t, f.orch, f.payer.address)
		require.NotNil(t, ticket)
		require.Equal(t, q.commitment, ticket.RecipientRandHash)
		require.Equal(t, q.face, ticket.FaceValue)
		require.Equal(t, q.odds, ticket.WinProb)
		require.Equal(t, q.expiry, ticket.Expiry)
		require.Contains(t, string(f.rejectAdmission(t, j, j.headers())), "invalid payment")
		c.advanceTo(t, ticket.Expiry)
		waitRedemptionRound(t, c, f.payer)
		receipt := waitSettlement(t, f, ticket)
		debit := new(big.Int).Sub(before, payerEscrow(t, f))
		require.Equal(t, q.face, debit, "broker debits the original payout exactly once")
		redemptionArtifact(t, map[string]any{"recipient": f.recipient.address, "gas_payer": f.redeemer.address,
			"ticket_hash": ticketHash(t, ticket), "transaction": receipt.TxHash, "escrow_debit": debit.String()})
	})
	t.Run("expired_payment_and_fresh_recovery", func(t *testing.T) {
		c.waitUnlockedRound(t, f.payer)
		j := f.jobWithPrice(t, "single-shot", ticketRunnerPrice(price, "fixed"))
		obtainNodeTicketChallenge(t, j, f.payer.address)
		j.signWhenReady(t, nil)
		q := readQuotedTicket(t, j.challenge)
		c.advanceTo(t, q.expiry)
		c.initializeRound(t, f.payer)
		var fresh paymentChallenge
		eventually(t, func() bool {
			status, body := httpJSON(t, http.MethodPost, f.orch.httpBase+"/refresh-payment", map[string]string{
				"sender": f.payer.address.Hex(), "manifest_id": j.challenge.ManifestID,
			}, nil)
			if status == http.StatusBadGateway && strings.Contains(string(body), "payment challenge unavailable") {
				return false
			}
			require.Equal(t, http.StatusOK, status, string(body))
			fresh = decodeChallenge(t, body)
			return readQuotedTicket(t, fresh).expiry > q.expiry+40
		}, envDuration(t, "E2E_ACCOUNTING_TIMEOUT", "20s"), 250*time.Millisecond, "Node must observe a block past the original challenge expiry")
		require.Contains(t, string(f.rejectAdmission(t, j, j.headers())), "invalid payment")
		db := openReadDB(t, paymentDB(f.orch))
		defer db.Close()
		var count int
		require.NoError(t, db.QueryRow("SELECT count(*) FROM winning_tickets WHERE payer_address=? AND recipient_rand_hash=?",
			f.payer.address.Hex(), q.commitment.Hex()).Scan(&count))
		require.Zero(t, count, "expired terms must not persist a winner")
		j.challenge = fresh
		j.payment = signedPayment{}
		j.signWhenReady(t, nil)
		j.submit(t)
	})
	t.Run("pending_winner_limits_full_batch", func(t *testing.T) {
		limited := *f
		limited.payer = c.newAccount(t, true)
		deposit, reserve := big.NewInt(20*price), big.NewInt(11*price/2)
		pool := c.call(t, "bondingManager", c.bonding, "getTranscoderPoolSize")[0].(*big.Int)
		c.fundPayer(t, limited.payer, deposit, new(big.Int).Mul(reserve, pool))
		limited.signer = startSigner(t, signerOptions{backend: "node", chain: c, account: limited.payer, orch: f.orch})
		c.waitUnlockedRound(t, limited.payer)
		batch := limited.jobWithPrice(t, "single-shot", ticketRunnerPrice(9*price/2, "fixed"))
		winner := limited.jobWithPrice(t, "single-shot", ticketRunnerPrice(price, "fixed"))
		obtainNodeTicketChallenge(t, batch, limited.payer.address)
		batch.signWhenReady(t, nil)
		require.Equal(t, 5, ticketCount(t, batch.payment))
		q := readQuotedTicket(t, batch.challenge)
		obtainNodeTicketChallenge(t, winner, limited.payer.address)
		winner.signWhenReady(t, nil)
		winner.submit(t)
		pending := observedWinning(t, f.orch, limited.payer.address)
		require.NotNil(t, pending)
		require.Equal(t, common.Hash{}, pending.Tx)

		available := new(big.Int).Sub(reserve, pending.FaceValue)
		require.GreaterOrEqual(t, available.Cmp(q.face), 0, "one ticket still fits")
		require.Negative(t, available.Cmp(new(big.Int).Mul(q.face, big.NewInt(5))), "the signed batch exceeds remaining collateral")
		require.Contains(t, string(limited.rejectAdmission(t, batch, batch.headers())), "payer funds unavailable")
		db := openReadDB(t, paymentDB(f.orch))
		defer db.Close()
		var count int
		require.NoError(t, db.QueryRow("SELECT count(*) FROM winning_tickets WHERE payer_address=?", limited.payer.address.Hex()).Scan(&count))
		require.Equal(t, 1, count, "a rejected batch must not partially persist")
		c.fundPayer(t, limited.payer, new(big.Int), new(big.Int).Mul(big.NewInt(2*price), pool))
		eventually(t, func() bool {
			status, body := httpJSON(t, http.MethodPost, batch.target(), nil, batch.headers())
			if status == http.StatusBadRequest && strings.Contains(string(body), "payer funds unavailable") {
				return false
			}
			batch.submitted(t, status, body)
			return true
		}, envDuration(t, "E2E_ACCOUNTING_TIMEOUT", "20s"), 250*time.Millisecond, "the original signed batch must succeed after replenishing reserve")
	})
}

func TestOnchainNodeTicketRedemptionDeadline(t *testing.T) {
	c := preflightChain(t)
	c.configureFunding(t)
	owner := c.call(t, "controller", c.controller, "owner")[0].(common.Address)
	if owner != c.funder {
		t.Skip("INFRASTRUCTURE: the disposable chain's funder must own Controller to shorten ticket validity")
	}
	const lifetime = uint64(40)
	length := c.call(t, "roundsManager", c.rounds, "roundLength")[0].(*big.Int).Uint64()
	if length < lifetime+5 || length > 1000 {
		t.Skipf("INFRASTRUCTURE: need rounds between %d and 1000 blocks, got %d", lifetime+5, length)
	}
	f := setupPaid(t, c, "node", "node", sameWallet, "", "", nil, paidSetupOptions{snapshot: true})
	data, err := c.contracts["ticketBroker"].Pack("setTicketValidityPeriod", big.NewInt(1))
	require.NoError(t, err)
	c.send(t, owner, c.fundingKey, common.Address{}, c.broker, data, new(big.Int))
	j := f.job(t, "fixed", "single-shot")
	headers := map[string]string{"Livepeer-Payer-Address": f.payer.address.Hex()}
	issueWithRoom := func(after uint64) (deadline, expiry uint64) {
		eventually(t, func() bool {
			c.initializeRound(t, f.payer)
			start := c.call(t, "roundsManager", c.rounds, "currentRoundStartBlock")[0].(*big.Int).Uint64()
			deadline = start + length
			if deadline <= after || c.block(t)+lifetime >= deadline {
				return false
			}
			status, body := httpJSON(t, http.MethodPost, j.target(), nil, headers)
			if status == http.StatusBadGateway && strings.Contains(string(body), "payment challenge unavailable") {
				return false // Node may still observe the previous round.
			}
			j.acceptChallenge(t, status, body)
			expiry = readQuotedTicket(t, j.challenge).expiry
			if expiry < start+lifetime {
				return false
			}
			require.Less(t, expiry, deadline, "challenge must expire before redemption closes")
			return true
		}, envDuration(t, "E2E_BLOCK_TIMEOUT", "3m"), 200*time.Millisecond, "issue a full challenge in an initialized round with sufficient time to redeem")
		return deadline, expiry
	}
	deadline, expiry := issueWithRoom(0)

	c.advanceTo(t, deadline-lifetime)
	eventually(t, func() bool {
		require.Less(t, c.block(t), deadline, "the issuing round should still be current")
		status, body := httpJSON(t, http.MethodPost, j.target(), nil, headers)
		if status == http.StatusPaymentRequired {
			j.acceptChallenge(t, status, body)
			require.Less(t, readQuotedTicket(t, j.challenge).expiry, deadline)
			return false // A worker still reading the earlier height can issue safe terms.
		}
		require.Equal(t, http.StatusBadGateway, status, string(body))
		require.Contains(t, string(body), "payment challenge unavailable")
		require.NotContains(t, string(body), "payment_params")
		return true
	}, envDuration(t, "E2E_BLOCK_TIMEOUT", "3m"), 200*time.Millisecond, "Node must reject issuance when the full challenge lifetime no longer fits")

	_, nextExpiry := issueWithRoom(deadline)
	require.Greater(t, nextExpiry, expiry, "issuance recovers in a fresh round")
}
