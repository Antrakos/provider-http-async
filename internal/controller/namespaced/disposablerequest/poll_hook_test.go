package disposablerequest

import (
	"testing"
	"time"

	"github.com/Antrakos/provider-http-async/apis/namespaced/disposablerequest/v1alpha2"
)

func TestJitteredPollIntervalHook(t *testing.T) {
	defaultPoll := 30 * time.Second
	jitter := 10 * time.Second

	if got := jitteredPollIntervalHook(0)(&v1alpha2.AsyncDisposableRequest{}, 0); got != defaultPoll {
		t.Fatalf("no jitter: want %v, got %v", defaultPoll, got)
	}

	hook := jitteredPollIntervalHook(jitter)
	for range 100 {
		if got := hook(&v1alpha2.AsyncDisposableRequest{}, 0); got < defaultPoll || got >= defaultPoll+jitter {
			t.Fatalf("with jitter: want in [%v, %v), got %v", defaultPoll, defaultPoll+jitter, got)
		}
	}
}
