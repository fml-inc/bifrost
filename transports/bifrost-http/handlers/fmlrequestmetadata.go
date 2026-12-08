package handlers

import (
	"context"
	"strconv"

	"github.com/fasthttp/router"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/logstore"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/valyala/fasthttp"
)

// FMLRequestMetadataRoute is the metadata-only request feed FML reads. It is the one log
// route meant to be published outside the gateway: unlike /api/logs it carries no message
// content, and it pages in write order (see logstore/fmlexport.go).
const FMLRequestMetadataRoute = "/api/fml/request-metadata"

// fmlRequestMetadataStore is the part of the log store the feed needs. It is asserted rather
// than added to logstore.LogStore so that stores without write-order sequencing are simply
// reported as unsupported. The hybrid store (object storage) always has the method and
// passes the call to the store under it, so over a store that cannot serve the feed the
// route exists and answers with an error instead of being absent.
type fmlRequestMetadataStore interface {
	ListFMLRequestMetadata(ctx context.Context, afterSeq int64, limit int) ([]logstore.FMLRequestMetadata, error)
}

// FMLRequestMetadataHandler serves the feed.
type FMLRequestMetadataHandler struct {
	store fmlRequestMetadataStore
}

// NewFMLRequestMetadataHandler returns nil when the configured log store does not have the
// feed method, so no route is registered for it. See fmlRequestMetadataStore for the
// hybrid store, which always has it.
func NewFMLRequestMetadataHandler(store logstore.LogStore) *FMLRequestMetadataHandler {
	feed, ok := store.(fmlRequestMetadataStore)
	if !ok {
		return nil
	}
	return &FMLRequestMetadataHandler{store: feed}
}

// RegisterRoutes registers the feed behind the same management authentication as the rest
// of /api.
func (h *FMLRequestMetadataHandler) RegisterRoutes(r *router.Router, middlewares ...schemas.BifrostHTTPMiddleware) {
	r.GET(FMLRequestMetadataRoute, lib.ChainMiddlewares(h.list, middlewares...))
}

type fmlRequestMetadataResponse struct {
	Rows []logstore.FMLRequestMetadata `json:"rows"`
	// NextAfter is the cursor for the next page: the highest sequence returned, or the
	// caller's own cursor when there was nothing new.
	NextAfter int64 `json:"next_after"`
	// More reports that the page was full, so another page may be waiting.
	More bool `json:"more"`
}

// list handles GET /api/fml/request-metadata?after=<seq>&limit=<n>.
func (h *FMLRequestMetadataHandler) list(ctx *fasthttp.RequestCtx) {
	after := int64(0)
	if raw := string(ctx.QueryArgs().Peek("after")); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed < 0 {
			SendError(ctx, fasthttp.StatusBadRequest, "after must be a non-negative integer")
			return
		}
		after = parsed
	}
	limit := logstore.MaxFMLRequestMetadataPage
	if raw := string(ctx.QueryArgs().Peek("limit")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 || parsed > logstore.MaxFMLRequestMetadataPage {
			SendError(ctx, fasthttp.StatusBadRequest, "limit must be between 1 and "+strconv.Itoa(logstore.MaxFMLRequestMetadataPage))
			return
		}
		limit = parsed
	}
	rows, err := h.store.ListFMLRequestMetadata(ctx, after, limit)
	if err != nil {
		logger.Error("failed to list FML request metadata: %v", err)
		SendError(ctx, fasthttp.StatusInternalServerError, "failed to list request metadata")
		return
	}
	next := after
	if len(rows) > 0 {
		next = rows[len(rows)-1].Seq
	}
	SendJSON(ctx, fmlRequestMetadataResponse{Rows: rows, NextAfter: next, More: len(rows) == limit})
}
