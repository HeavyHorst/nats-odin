// Generate ephemeral credentials using the upstream NATS libraries as an oracle.
package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: fixtures OUTPUT_DIR")
	}
	directory := os.Args[1]
	operator := must(nkeys.CreateOperator())
	account := must(nkeys.CreateAccount())
	user := must(nkeys.CreateUser())
	other := must(nkeys.CreateUser())
	accountPublic := must(account.PublicKey())
	userPublic := must(user.PublicKey())
	operatorJWT := must(jwt.NewOperatorClaims(must(operator.PublicKey())).Encode(operator))
	accountJWT := must(jwt.NewAccountClaims(accountPublic).Encode(operator))
	userJWT := must(jwt.NewUserClaims(userPublic).Encode(account))
	userSeed := must(user.Seed())
	otherSeed := must(other.Seed())
	write := func(name string, data []byte) {
		if err := os.WriteFile(filepath.Join(directory, name), data, 0600); err != nil {
			log.Fatal(err)
		}
	}
	write("user.seed", userSeed)
	write("other.seed", otherSeed)
	write("user.jwt", []byte(userJWT))
	write("user.creds", must(jwt.FormatUserConfig(userJWT, userSeed)))
	write("wrong.creds", must(jwt.FormatUserConfig(userJWT, otherSeed)))
	write("creds.conf", fmt.Appendf(nil, "operator: %q\nresolver: MEMORY\nresolver_preload: { %s: %q }\n", operatorJWT, accountPublic, accountJWT))
	write("nkey.conf", fmt.Appendf(nil, "authorization: {users: [{nkey: %q}]}\n", userPublic))
	write("user.conf", fmt.Appendf(nil, "authorization: {user: odin, password: %q}\n", "test\"with\\escape"))
	write("token.conf", fmt.Appendf(nil, "authorization: {token: %q}\n", "test\"with\\escape"))
}

func must[T any](value T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return value
}
