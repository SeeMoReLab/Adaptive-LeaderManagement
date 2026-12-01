package client

import (
	"math/big"
	"strconv"

	"github.com/michael112233/pbft/config"
	"github.com/michael112233/pbft/core"
)

// accountPicker picks the two accounts of each transaction (config/workload.go).
// Every transaction transfers 1 between them.

type accountPicker struct {
	accounts int64
	uniform  bool
	seed     uint64
}

func newAccountPicker(cfg *config.Config, clientID int) accountPicker {
	return accountPicker{
		accounts: int64(cfg.AccountCount()),
		uniform:  cfg.AccountAccessMode() == config.AccountAccessUniform,
		seed:     splitmix64(uint64(clientID)),
	}
}

// pair is transaction id's sender and receiver: under "cyclic" id%N and (id+1)%N,
// the dummy workload's pattern; under "uniform" two distinct accounts, each
// uniform over [0, N).
func (p accountPicker) pair(id int64) (from, to int64) {
	n := p.accounts
	if n == 0 {
		// A Client built without NewClient (as tests do) picks as the default
		// config does: 26 accounts, cyclic.
		n = int64((&config.Config{}).AccountCount())
	}
	if !p.uniform {
		return id % n, (id + 1) % n
	}
	h := splitmix64(p.seed ^ uint64(id))
	from = int64(h % uint64(n))
	to = (from + 1 + int64(splitmix64(h)%uint64(n-1))) % n
	return from, to
}

func (p accountPicker) tx(id int64) core.Transaction {
	from, to := p.pair(id)
	return core.NewTransaction(strconv.FormatInt(from, 10), strconv.FormatInt(to, 10), big.NewInt(1))
}

// splitmix64 is SplitMix64's output function: a fast 64-bit mix whose outputs are
// uniform enough to pick accounts.
func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
