package main

import (
	"context"
	"log"
	"net/http"

	"github.com/m-rap/ledger-go"
	"github.com/m-rap/ledger-go/graph"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/playground"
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

	http.Handle("/", playground.Handler("ledger GraphQL", "/query"))
	http.Handle("/query", srv)

	log.Println("GraphQL server listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
