package main

import (
	"context"
	"fmt"
	"log"

	"github.com/m-rap/ledger-go/client"
)

func main() {
	ctx := context.Background()
	defer ctx.Done()

	c := client.New("http://localhost:8080/query")

	created, err := c.AddAccount(ctx, client.CreateAccountInput{
		Name: "Assets:Cash",
	})
	if err != nil {
		log.Fatalf("add account: %v", err)
	}

	fetched, err := c.GetAccount(ctx, created.Name)
	if err != nil {
		log.Fatalf("get account: %v", err)
	}

	fmt.Printf("fetched %s %s\n", fetched.ID, fetched.Name)
}
