package gateway

import (
	"context"
	"net/http"

	"tagfs/internal/api"
	"tagfs/internal/auth"
	"tagfs/internal/httpjson"
)

func (g *Gateway) registerMetadata(mux *http.ServeMux) {
	for path, handler := range map[string]http.HandlerFunc{
		api.PathFileAddTags:           handleTags(g.meta.AddTags),
		api.PathFileRemoveTags:        handleTags(g.meta.RemoveTags),
		api.PathFileRename:            g.handleRename,
		api.PathFileDelete:            g.handleDelete,
		api.PathFileQuery:             g.handleQuery,
		api.PathFileList:              g.handleList,
		api.PathFileDeleteByQuery:     g.handleDeleteByQuery,
		api.PathFileAddTagsByQuery:    handleTagsByQuery(g.meta.AddTagsByQuery),
		api.PathFileRemoveTagsByQuery: handleTagsByQuery(g.meta.RemoveTagsByQuery),
	} {
		mux.HandleFunc("POST "+path, g.limitTime(handler))
	}
}

func (g *Gateway) limitTime(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), g.timeout)
		defer cancel()
		next(w, r.WithContext(ctx))
	}
}

func handleAuthCheck(w http.ResponseWriter, r *http.Request) {
	httpjson.Write(w, http.StatusOK, api.AuthCheckResponse{User: auth.UserFrom(r.Context())})
}

func handleTags(change func(context.Context, api.TagsRequest) (int, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req api.TagsRequest
		if !httpjson.Read(w, r, &req, maxSmallBodyBytes) {
			return
		}
		req.User = auth.UserFrom(r.Context())
		addToLog(r, "request_id", req.RequestID)
		addToLog(r, "file_id", req.FileID)
		version, err := change(r.Context(), req)
		writeVersion(w, version, err)
	}
}

func (g *Gateway) handleRename(w http.ResponseWriter, r *http.Request) {
	var req api.RenameRequest
	if !httpjson.Read(w, r, &req, maxSmallBodyBytes) {
		return
	}
	req.User = auth.UserFrom(r.Context())
	addToLog(r, "request_id", req.RequestID)
	addToLog(r, "file_id", req.FileID)
	version, err := g.meta.Rename(r.Context(), req)
	writeVersion(w, version, err)
}

func (g *Gateway) handleDelete(w http.ResponseWriter, r *http.Request) {
	var req api.DeleteRequest
	if !httpjson.Read(w, r, &req, maxSmallBodyBytes) {
		return
	}
	req.User = auth.UserFrom(r.Context())
	addToLog(r, "request_id", req.RequestID)
	addToLog(r, "file_id", req.FileID)
	version, err := g.meta.Delete(r.Context(), req)
	writeVersion(w, version, err)
}

func (g *Gateway) handleQuery(w http.ResponseWriter, r *http.Request) {
	var req api.QueryRequest
	if !httpjson.Read(w, r, &req, maxSmallBodyBytes) {
		return
	}
	req.User = auth.UserFrom(r.Context())
	files, err := g.meta.Query(r.Context(), req)
	writeFileInfos(w, files, err)
}

func (g *Gateway) handleList(w http.ResponseWriter, r *http.Request) {
	var req api.ListRequest
	if !httpjson.Read(w, r, &req, maxSmallBodyBytes) {
		return
	}
	req.User = auth.UserFrom(r.Context())
	files, err := g.meta.List(r.Context(), req)
	writeFileInfos(w, files, err)
}

func (g *Gateway) handleDeleteByQuery(w http.ResponseWriter, r *http.Request) {
	var req api.DeleteByQueryRequest
	if !httpjson.Read(w, r, &req, maxSmallBodyBytes) {
		return
	}
	req.User = auth.UserFrom(r.Context())
	addToLog(r, "request_id", req.RequestID)
	done, err := g.meta.DeleteByQuery(r.Context(), req)
	writeBulk(w, done, err)
}

func handleTagsByQuery(change func(context.Context, api.TagsByQueryRequest) (map[string]int, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req api.TagsByQueryRequest
		if !httpjson.Read(w, r, &req, maxSmallBodyBytes) {
			return
		}
		req.User = auth.UserFrom(r.Context())
		addToLog(r, "request_id", req.RequestID)
		done, err := change(r.Context(), req)
		writeBulk(w, done, err)
	}
}

func writeVersion(w http.ResponseWriter, version int, err error) {
	if err != nil {
		writeError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, api.VersionResponse{Version: version})
}

func writeBulk(w http.ResponseWriter, done map[string]int, err error) {
	if err != nil {
		writeError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, api.BulkResponse{Done: done})
}

func writeFileInfos(w http.ResponseWriter, files []api.File, err error) {
	if err != nil {
		writeError(w, err)
		return
	}
	infos := make([]api.FileInfo, 0, len(files))
	for _, file := range files {
		infos = append(infos, api.FileInfo{
			FileID:  file.FileID,
			Name:    file.Name,
			Tags:    file.Tags,
			Version: file.Version,
		})
	}
	httpjson.Write(w, http.StatusOK, api.FileInfosResponse{Files: infos})
}
