# Imagen de un nodo del sistema: los programas store, meta y gateway, y el
# script node.sh que los arranca. El cliente tiene su propia imagen
# (Dockerfile.client).
#
# Se construye desde la carpeta native:
#
#	docker build -t tagfs-node .
#
# Tiene dos etapas. La primera compila con Go; la segunda solo copia los
# programas ya compilados, así la imagen final no lleva Go ni el código.

# --- Etapa 1: compilar -------------------------------------------------------
FROM golang:1.27-alpine AS build
WORKDIR /src

# Primero solo go.mod y go.sum: si no cambian, Docker reutiliza las
# dependencias ya descargadas aunque cambie el código.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
# CGO_ENABLED=0: programas que no dependen de librerías de C del sistema.
# -trimpath: no guarda dentro las rutas de la máquina donde se compiló.
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/store ./cmd/meta ./cmd/gateway

# --- Etapa 2: la imagen que se usa -------------------------------------------
FROM alpine:3.21

# Un usuario sin privilegios: si alguien entrara por un fallo de los
# programas, no sería administrador del contenedor.
RUN adduser -D -H -u 10001 tagfs && mkdir /data && chown tagfs /data

COPY --from=build /out/ /usr/local/bin/
COPY deploy/node.sh /usr/local/bin/node.sh

USER tagfs
# Los contenidos del store (/data/store) y el log de Raft de meta (/data/raft)
# se guardan aquí. Docker la monta como volumen para que sobrevivan aunque el
# contenedor se borre.
VOLUME /data
# 8100 gateway, 8101 store, 8102 meta.
EXPOSE 8100 8101 8102

ENTRYPOINT ["/bin/sh", "/usr/local/bin/node.sh"]
