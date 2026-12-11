package connector

import (
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/pagination"
)

func parseCursorFromToken(i string, resourceID *v2.ResourceId) (*pagination.Bag, string, error) {
	page, err := parsePageToken(i, resourceID)
	if err != nil {
		return nil, "", err
	}
	return page.bag, page.cursor, nil
}

func isLastPage(count int, pageSize int) bool {
	return count < pageSize
}
