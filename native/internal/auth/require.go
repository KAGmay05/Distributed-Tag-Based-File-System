package auth

import (
	"context"
	"net/http"

	"tagfs/internal/api"
	"tagfs/internal/httpjson"
)

type userKey struct{}

func (u *Users) Require(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name, password, ok := r.BasicAuth()
		if !ok || !u.Check(name, password) {
			w.Header().Set("WWW-Authenticate", `Basic realm="tagfs"`)
			httpjson.WriteError(w, api.Unauthorized, "usuario o contraseña incorrectos")
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userKey{}, name)))
	})
}

func UserFrom(ctx context.Context) string {
	name, _ := ctx.Value(userKey{}).(string)
	return name
}
