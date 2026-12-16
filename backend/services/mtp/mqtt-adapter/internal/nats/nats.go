package nats

import (
	"log"
	"net/url"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/OktopUSP/oktopus/backend/services/mqtt-adapter/internal/config"
)

const (
	CORE_SUBJECT_PREFIX   = "device."
	PUBLISH_ASYNC_TIMEOUT = 30 * time.Second
	STREAM_NAME           = "mqtt"
	BUCKET_NAME           = "devices-auth"
	BUCKET_DESCRIPTION    = "Devices authentication"
)

func StartNatsClient(c config.Nats) (
	jetstream.KeyValue,
	func(string, []byte) error,
	func(string, func(*nats.Msg)) error,
) {

	var (
		nc  *nats.Conn
		err error
	)

	opts := defineOptions(c)

	log.Printf("Connecting to NATS server %s", redactedUrl(c.Url))

	for {
		nc, err = nats.Connect(c.Url, opts...)
		if err != nil {
			time.Sleep(5 * time.Second)
			continue
		}
		break
	}
	log.Printf("Successfully connected to NATS server %s", redactedUrl(c.Url))

	// Sin tope de espera, un PublishAsync cuyo ack nunca llega se queda pendiente para siempre;
	// al juntar el máximo (4000 por defecto) el cliente deja de publicar y todo falla con
	// "stalled with too many outstanding async published messages".
	js, err := jetstream.New(nc,
		jetstream.WithPublishAsyncTimeout(PUBLISH_ASYNC_TIMEOUT),
		jetstream.WithPublishAsyncErrHandler(func(_ jetstream.JetStream, msg *nats.Msg, err error) {
			log.Printf("jetstream message to %s was not acked: %q", msg.Subject, err)
		}),
	)
	if err != nil {
		log.Fatalf("Failed to create JetStream client: %v", err)
	}

	kv, err := js.CreateOrUpdateKeyValue(c.Ctx, jetstream.KeyValueConfig{
		Bucket:      BUCKET_NAME,
		Description: BUCKET_DESCRIPTION,
	})
	if err != nil {
		log.Fatalf("Failed to create KeyValue store: %v", err)
	}

	return kv, publisher(nc, js), subscriber(nc)
}

func subscriber(nc *nats.Conn) func(string, func(*nats.Msg)) error {
	return func(subject string, handler func(*nats.Msg)) error {
		_, err := nc.Subscribe(subject, handler)
		if err != nil {
			log.Printf("error to subscribe to subject %s error: %q", subject, err)
		}
		return err
	}
}

// Las respuestas USP (device.*) van por NATS core: el controller las espera con una
// suscripción core y ningún stream captura device.>, así que con JetStream el ack nunca
// llega y cada respuesta deja un publish pendiente. Lo demás (status, info) sí tiene stream.
func publisher(nc *nats.Conn, js jetstream.JetStream) func(string, []byte) error {
	return func(subject string, payload []byte) error {
		if strings.HasPrefix(subject, CORE_SUBJECT_PREFIX) {
			err := nc.Publish(subject, payload)
			if err != nil {
				log.Printf("error to send nats message: %q", err)
			}
			return err
		}
		_, err := js.PublishAsync(subject, payload)
		if err != nil {
			log.Printf("error to send jetstream message: %q", err)
		}
		return err
	}
}

func defineOptions(c config.Nats) []nats.Option {
	var opts []nats.Option

	opts = append(opts, nats.Name(c.Name))
	opts = append(opts, nats.MaxReconnects(-1))
	opts = append(opts, nats.ReconnectWait(5*time.Second))
	opts = append(opts, nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
		log.Printf("Got disconnected! Reason: %q\n", err)
	}))
	opts = append(opts, nats.ReconnectHandler(func(nc *nats.Conn) {
		log.Printf("Got reconnected to %v!\n", nc.ConnectedUrl())
	}))
	opts = append(opts, nats.ClosedHandler(func(nc *nats.Conn) {
		log.Printf("Connection closed. Reason: %q\n", nc.LastError())
	}))
	if c.EnableTls {
		log.Printf("Load certificates: %s and %s\n", c.Cert.CertFile, c.Cert.KeyFile)
		opts = append(opts, nats.RootCAs(c.Cert.CaFile))
		opts = append(opts, nats.ClientCert(c.Cert.CertFile, c.Cert.KeyFile))
	}

	return opts
}

// URL de NATS para el log, con la contraseña oculta: la URL lleva usuario y contraseña
func redactedUrl(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "(URL de NATS inválida)"
	}
	return u.Redacted()
}
