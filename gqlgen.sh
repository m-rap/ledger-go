rm -f model_gen.go graph/model_gen.go graph/generated.go graph/model/models_gen.go graph/schema.resolvers.go
go get github.com/99designs/gqlgen/codegen@v0.17.98
go get github.com/99designs/gqlgen@v0.17.98
go run github.com/99designs/gqlgen generate