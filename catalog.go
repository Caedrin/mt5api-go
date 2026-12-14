package mt5

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

type BrokerEntry struct {
	Company string `json:"companyName"`
	Results []struct {
		Name   string
		Access []string
	}
}

// SearchBrokers returns the SDK directory's company, server and node listings.
func SearchBrokers(ctx context.Context, keyword string) ([]BrokerEntry, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, directoryURL+"?company="+url.QueryEscape(keyword), nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("broker directory returned HTTP %d", resp.StatusCode)
	}
	var entries []BrokerEntry
	err = json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&entries)
	return entries, err
}
