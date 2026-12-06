// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package cache

import (
	"testing"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
)

func partial(name, version string) *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", ResourceVersion: version}}
}

func trackerRecordingAdds(skip map[string]string) (*deliveryTracker, *[]string) {
	var added []string
	inner := toolscache.ResourceEventHandlerFuncs{AddFunc: func(obj any) { added = append(added, obj.(*metav1.PartialObjectMetadata).Name) }}
	return newDeliveryTracker(inner, skip), &added
}

func TestAReplayedObjectChangedSinceThePreviousHandlerReceivedItIsDelivered(t *testing.T) {
	tracker, added := trackerRecordingAdds(map[string]string{"ns/same": "1", "ns/changed": "1"})

	tracker.OnAdd(partial("same", "1"), true)
	tracker.OnAdd(partial("changed", "2"), true)

	assert.Equal(t, []string{"changed"}, *added)
}

func TestASkippedKeyIsSpentByItsFirstEventSoARecreatedObjectIsDelivered(t *testing.T) {
	tracker, added := trackerRecordingAdds(map[string]string{"ns/a": "1", "ns/b": "1"})

	tracker.OnDelete(partial("a", "1"))
	tracker.OnAdd(partial("a", "1"), false)
	tracker.OnAdd(partial("b", "1"), true)
	tracker.OnDelete(partial("b", "1"))
	tracker.OnAdd(partial("b", "1"), true)

	assert.Equal(t, []string{"a", "b"}, *added)
}

func TestASnapshotTakenWhileTheHandlerStillRunsHoldsTheObjectItIsHandling(t *testing.T) {
	handling, release := make(chan struct{}), make(chan struct{})
	inner := toolscache.ResourceEventHandlerFuncs{
		AddFunc:    func(any) { handling <- struct{}{}; <-release },
		UpdateFunc: func(any, any) { handling <- struct{}{}; <-release },
	}
	tracker := newDeliveryTracker(inner, nil)

	done := make(chan struct{})
	go func() { defer close(done); tracker.OnAdd(partial("a", "1"), true) }()
	<-handling
	duringAdd := tracker.snapshot()
	release <- struct{}{}
	<-done

	done = make(chan struct{})
	go func() { defer close(done); tracker.OnUpdate(partial("a", "1"), partial("a", "2")) }()
	<-handling
	duringUpdate := tracker.snapshot()
	release <- struct{}{}
	<-done

	assert.Equal(t, map[string]string{"ns/a": "1"}, duringAdd, "a replacement must skip an object the previous handler is handling")
	assert.Equal(t, map[string]string{"ns/a": "2"}, duringUpdate)
}

func TestTheTrackerRecordsWhatItsHandlerReceivedForAReplacement(t *testing.T) {
	tracker, _ := trackerRecordingAdds(nil)

	tracker.OnAdd(partial("a", "1"), true)
	tracker.OnAdd(partial("b", "1"), true)
	tracker.OnUpdate(partial("b", "1"), partial("b", "2"))
	tracker.OnDelete(partial("a", "1"))

	assert.Equal(t, map[string]string{"ns/b": "2"}, tracker.snapshot())
}
