# One broker in a container. compose.yaml starts three of them.

FROM golang:1 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /acklog .

# It needs nothing but the program itself.
FROM scratch
COPY --from=build /acklog /acklog
ENTRYPOINT ["/acklog"]
