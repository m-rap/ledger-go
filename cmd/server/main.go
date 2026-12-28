package main

import (
	"context"
	"log"
	"net/http"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/playground"
	ledger "github.com/m-rap/ledger-go"
	"github.com/m-rap/ledger-go/graph"
)

func main() {
	store, err := ledger.OpenOrCreate(context.Background(), "./ledger.db")
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer store.Close()

	srv := handler.NewDefaultServer(graph.NewExecutableSchema(graph.Config{
		Resolvers: &graph.Resolver{Store: store},
	}))

	http.Handle("/", playground.Handler("Ledger GraphQL", "/query"))
	http.Handle("/query", srv)

	log.Println("GraphQL server listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
