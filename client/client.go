package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

type Client struct {
	Endpoint   string
	HTTPClient *http.Client
}

func New(endpoint string) *Client {
	return &Client{
		Endpoint:   endpoint,
		HTTPClient: &http.Client{Timeout: 10 * time.Second},
	}
}

type AccountDTO struct {
	ID           string  `json:"id"`
	Name         string  `json:"name"`
	LatestHistID *string `json:"latestHistID,omitempty"`
}

type CreateAccountInput struct {
	Name     string  `json:"name"`
	ParentID *string `json:"parentID,omitempty"`
}

type gqlRequest struct {
	Query     string         `json:"query"`
	Variables map[string]any `json:"variables,omitempty"`
}

type gqlResponse[T any] struct {
	Data   T `json:"data"`
	Errors []struct {
		Message string `json:"message"`
	} `json:"errors"`
}

func (c *Client) do(ctx context.Context, query string, vars map[string]any, out any) error {
	payload, err := json.Marshal(gqlRequest{Query: query, Variables: vars})
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("graphql http status %d", resp.StatusCode)
	}

	var decoded gqlResponse[json.RawMessage]
	if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil {
		return err
	}
	if len(decoded.Errors) > 0 {
		return fmt.Errorf("graphql error: %s", decoded.Errors[0].Message)
	}
	if out != nil && len(decoded.Data) > 0 {
		return json.Unmarshal(decoded.Data, out)
	}
	return nil
}

func (c *Client) AddAccount(ctx context.Context, input CreateAccountInput) (*AccountDTO, error) {
	const q = `
		mutation($input: CreateAccountInput!) {
			addAccount(input: $input) {
				id
				name
				latestHistID
			}
		}
	`
	var data struct {
		AddAccount *AccountDTO `json:"addAccount"`
	}
	if err := c.do(ctx, q, map[string]any{"input": input}, &data); err != nil {
		return nil, err
	}
	return data.AddAccount, nil
}

func (c *Client) GetAccount(ctx context.Context, name string) (*AccountDTO, error) {
	const q = `
		query($name: String!) {
			account(name: $name) {
				id
				name
				latestHistID
			}
		}
	`
	var data struct {
		Account *AccountDTO `json:"account"`
	}
	if err := c.do(ctx, q, map[string]any{"name": name}, &data); err != nil {
		return nil, err
	}
	return data.Account, nil
}
