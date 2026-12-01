package execution

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"

	"github.com/michael112233/pbft/core"
)

type Result struct {
	Success bool
	Error   string
}

// StateMachine is the replicated application.
type StateMachine interface {
	Apply(core.ClientMsg) Result

	Snapshot() []byte

	Fits([]byte) error

	Restore([]byte) error
}

// defaultBalance is every balance at startup.
const defaultBalance int64 = 999_999_999_999

// stateDigestTag separates state digests from every other hash in the system.
const stateDigestTag = "pbft-state-v1"

const (
	snapshotHeaderBytes   = 9 // accounts (uint64) and schema (one byte)
	schemaSingle          = 0
	schemaCheckingSavings = 1
)

// AccountStateMachine is a fixed set of accounts (config/workload.go). Each
// transaction transfers its amount from Sender's to Receiver's account, given as
// decimal ids in [0, accounts): SmallBank's SendPayment.
//

//

type AccountStateMachine struct {
	accounts        int
	checkingSavings bool
	balances        []int64
}

func NewAccountStateMachine(accounts int, checkingSavings bool) *AccountStateMachine {
	n := accounts
	if checkingSavings {
		n *= 2
	}
	balances := make([]int64, n)
	for i := range balances {
		balances[i] = defaultBalance
	}
	return &AccountStateMachine{accounts: accounts, checkingSavings: checkingSavings, balances: balances}
}

func (sm *AccountStateMachine) Apply(msg core.ClientMsg) Result {
	if msg.Txn.Sender == "" && msg.Txn.Receiver == "" && msg.Txn.Amount == nil {
		return Result{Success: false, Error: "missing transaction"}
	}
	if msg.Txn.Sender == "" {
		return Result{Success: false, Error: "missing sender"}
	}
	if msg.Txn.Receiver == "" {
		return Result{Success: false, Error: "missing receiver"}
	}
	if msg.Txn.Amount == nil {
		return Result{Success: false, Error: "missing amount"}
	}
	if msg.Txn.Amount.Sign() < 0 {
		return Result{Success: false, Error: "negative amount"}
	}
	if !msg.Txn.Amount.IsInt64() {
		return Result{Success: false, Error: "amount too large"}
	}
	from, ok := sm.account(msg.Txn.Sender)
	if !ok {
		return Result{Success: false, Error: "unknown account " + msg.Txn.Sender}
	}
	to, ok := sm.account(msg.Txn.Receiver)
	if !ok {
		return Result{Success: false, Error: "unknown account " + msg.Txn.Receiver}
	}
	amount := msg.Txn.Amount.Int64()
	if sm.balances[from] < amount {
		return Result{Success: false, Error: "insufficient funds"}
	}
	if from != to && sm.balances[to] > math.MaxInt64-amount {
		return Result{Success: false, Error: "balance overflow"}
	}
	sm.balances[from] -= amount
	sm.balances[to] += amount
	return Result{Success: true}
}

// account parses a decimal account id; its index in balances is the account's
// (checking) balance.
func (sm *AccountStateMachine) account(id string) (int, bool) {
	v, err := strconv.ParseInt(id, 10, 64)
	if err != nil || v < 0 || v >= int64(sm.accounts) {
		return 0, false
	}
	return int(v), true
}

// BalanceOf is account id's balance (its checking balance under checkingSavings).
func (sm *AccountStateMachine) BalanceOf(id int) int64 {
	return sm.balances[id]
}

// SavingsOf is customer id's savings balance; only under checkingSavings.
func (sm *AccountStateMachine) SavingsOf(id int) int64 {
	return sm.balances[sm.accounts+id]
}

func (sm *AccountStateMachine) Snapshot() []byte {
	b := make([]byte, snapshotHeaderBytes+8*len(sm.balances))
	binary.LittleEndian.PutUint64(b, uint64(sm.accounts))
	if sm.checkingSavings {
		b[8] = schemaCheckingSavings
	}
	for i, v := range sm.balances {
		binary.LittleEndian.PutUint64(b[snapshotHeaderBytes+8*i:], uint64(v))
	}
	return b
}

func (sm *AccountStateMachine) Fits(snapshot []byte) error {
	if len(snapshot) != snapshotHeaderBytes+8*len(sm.balances) {
		return fmt.Errorf("snapshot of %d bytes, this state needs %d", len(snapshot), snapshotHeaderBytes+8*len(sm.balances))
	}
	if accounts := binary.LittleEndian.Uint64(snapshot); accounts != uint64(sm.accounts) {
		return fmt.Errorf("snapshot of %d accounts, this state has %d", accounts, sm.accounts)
	}
	if (snapshot[8] == schemaCheckingSavings) != sm.checkingSavings || snapshot[8] > schemaCheckingSavings {
		return fmt.Errorf("snapshot schema %d does not match this state's", snapshot[8])
	}
	return nil
}

func (sm *AccountStateMachine) Restore(snapshot []byte) error {
	if err := sm.Fits(snapshot); err != nil {
		return err
	}
	for i := range sm.balances {
		sm.balances[i] = int64(binary.LittleEndian.Uint64(snapshot[snapshotHeaderBytes+8*i:]))
	}
	return nil
}

// Digest is a snapshot's checkpoint digest
func Digest(snapshot []byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(stateDigestTag))
	h.Write(snapshot)
	var d [32]byte
	h.Sum(d[:0])
	return d
}
