FROM golang:1.26 AS build
WORKDIR /src
COPY . .
WORKDIR /src/examples/kubernetes
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /app .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /app /app
ENTRYPOINT ["/app"]
