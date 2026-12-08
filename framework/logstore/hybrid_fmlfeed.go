package logstore

import (
	"context"
	"errors"
)

// errFMLFeedUnsupported is returned when the store under the hybrid store cannot serve
// FML's request-metadata feed.
var errFMLFeedUnsupported = errors.New("logstore: the underlying log store does not serve the FML request-metadata feed")

// ListFMLRequestMetadata serves FML's request-metadata feed from the database under the
// hybrid store. The feed reads only columns that stay on the row when content is offloaded
// (see fmlRequestMetadataColumns; token_usage is kept in the database), so it needs nothing
// from object storage. Without this method the HTTP transport, which finds the feed by
// asserting for it on the configured store, registers no route once object storage is on.
func (h *HybridLogStore) ListFMLRequestMetadata(ctx context.Context, afterSeq int64, limit int) ([]FMLRequestMetadata, error) {
	feed, ok := h.inner.(interface {
		ListFMLRequestMetadata(ctx context.Context, afterSeq int64, limit int) ([]FMLRequestMetadata, error)
	})
	if !ok {
		return nil, errFMLFeedUnsupported
	}
	return feed.ListFMLRequestMetadata(ctx, afterSeq, limit)
}
