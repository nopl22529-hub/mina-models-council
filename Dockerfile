FROM golang:1.27-alpine AS build
WORKDIR /src
COPY src/ ./
RUN CGO_ENABLED=0 go build -ldflags "-s -w" -o /mina-models-council .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates ffmpeg
COPY --from=build /mina-models-council /usr/local/bin/mina-models-council
ENV MINA_COUNCIL_DATA=/data
VOLUME ["/data"]
EXPOSE 8790
CMD ["mina-models-council", "-server"]
