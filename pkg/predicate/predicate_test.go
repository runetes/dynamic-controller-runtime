// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package predicate_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/runetes/dynamic-controller-runtime/pkg/client"
	"github.com/runetes/dynamic-controller-runtime/pkg/event"
	"github.com/runetes/dynamic-controller-runtime/pkg/predicate"
)

func metadata(mutate func(*metav1.PartialObjectMetadata)) *metav1.PartialObjectMetadata {
	obj := &metav1.PartialObjectMetadata{}
	obj.SetName("a")
	obj.SetGeneration(1)
	obj.SetResourceVersion("10")
	obj.SetLabels(map[string]string{"app": "a"})
	obj.SetAnnotations(map[string]string{"note": "a"})
	if mutate != nil {
		mutate(obj)
	}
	return obj
}

func unstructuredFrom(m *metav1.PartialObjectMetadata) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{}}
	obj.SetName(m.GetName())
	obj.SetGeneration(m.GetGeneration())
	obj.SetResourceVersion(m.GetResourceVersion())
	obj.SetLabels(m.GetLabels())
	obj.SetAnnotations(m.GetAnnotations())
	return obj
}

// updateFrom applies p to an update from the base object to base+mutate, both as
// metadata-only and as unstructured objects, and requires both to agree.
func updateFrom(t *testing.T, p predicate.Predicate, mutate func(*metav1.PartialObjectMetadata)) bool {
	t.Helper()
	oldObj, newObj := metadata(nil), metadata(mutate)
	onMetadata := p.Update(event.UpdateEvent{ObjectOld: oldObj, ObjectNew: newObj})
	onUnstructured := p.Update(event.UpdateEvent{ObjectOld: unstructuredFrom(oldObj), ObjectNew: unstructuredFrom(newObj)})
	assert.Equal(t, onMetadata, onUnstructured, "metadata and unstructured objects disagree")
	return onMetadata
}

func bumpGeneration(o *metav1.PartialObjectMetadata)      { o.SetGeneration(2) }
func bumpResourceVersion(o *metav1.PartialObjectMetadata) { o.SetResourceVersion("11") }
func relabel(o *metav1.PartialObjectMetadata)             { o.SetLabels(map[string]string{"app": "b"}) }
func reannotate(o *metav1.PartialObjectMetadata)          { o.SetAnnotations(map[string]string{"note": "b"}) }

func TestGenerationChangedPredicate(t *testing.T) {
	p := predicate.GenerationChangedPredicate{}

	assert.True(t, updateFrom(t, p, bumpGeneration))
	assert.False(t, updateFrom(t, p, bumpResourceVersion))
	assert.True(t, p.Create(event.CreateEvent{Object: metadata(nil)}), "non-update events pass")
}

func TestResourceVersionChangedPredicate(t *testing.T) {
	p := predicate.ResourceVersionChangedPredicate{}

	assert.True(t, updateFrom(t, p, bumpResourceVersion))
	assert.False(t, updateFrom(t, p, relabel))
	assert.True(t, p.Delete(event.DeleteEvent{Object: metadata(nil)}))
}

func TestLabelChangedPredicate(t *testing.T) {
	p := predicate.LabelChangedPredicate{}

	assert.True(t, updateFrom(t, p, relabel))
	assert.False(t, updateFrom(t, p, reannotate))
	assert.True(t, p.Generic(event.GenericEvent{Object: metadata(nil)}))
}

func TestAnnotationChangedPredicate(t *testing.T) {
	p := predicate.AnnotationChangedPredicate{}

	assert.True(t, updateFrom(t, p, reannotate))
	assert.False(t, updateFrom(t, p, bumpGeneration))
}

func TestChangedPredicatesRejectAnUpdateMissingAnObject(t *testing.T) {
	for name, p := range map[string]predicate.Predicate{
		"generation":      predicate.GenerationChangedPredicate{},
		"resourceVersion": predicate.ResourceVersionChangedPredicate{},
		"labels":          predicate.LabelChangedPredicate{},
		"annotations":     predicate.AnnotationChangedPredicate{},
	} {
		assert.False(t, p.Update(event.UpdateEvent{ObjectNew: metadata(nil)}), name+": no old object")
		assert.False(t, p.Update(event.UpdateEvent{ObjectOld: metadata(nil)}), name+": no new object")
	}
}

func TestFuncsDefaultsToAcceptingEveryEvent(t *testing.T) {
	p := predicate.Funcs{UpdateFunc: func(event.UpdateEvent) bool { return false }}

	assert.True(t, p.Create(event.CreateEvent{}))
	assert.True(t, p.Delete(event.DeleteEvent{}))
	assert.True(t, p.Generic(event.GenericEvent{}))
	assert.False(t, p.Update(event.UpdateEvent{}))
}

func TestNewPredicateFuncsFiltersTheNewObjectOnUpdate(t *testing.T) {
	isA := predicate.NewPredicateFuncs(func(o client.Object) bool { return o.GetName() == "a" })
	b := metadata(func(o *metav1.PartialObjectMetadata) { o.SetName("b") })

	assert.True(t, isA.Create(event.CreateEvent{Object: metadata(nil)}))
	assert.False(t, isA.Delete(event.DeleteEvent{Object: b}))
	assert.False(t, isA.Generic(event.GenericEvent{Object: b}))
	assert.False(t, isA.Update(event.UpdateEvent{ObjectOld: metadata(nil), ObjectNew: b}))
	assert.True(t, isA.Update(event.UpdateEvent{ObjectOld: b, ObjectNew: metadata(nil)}))
}

var (
	accept = predicate.Funcs{}
	reject = predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
)

// accepts reports, per event kind, whether p lets the event through.
func accepts(p predicate.Predicate) [4]bool {
	return [4]bool{
		p.Create(event.CreateEvent{}),
		p.Update(event.UpdateEvent{}),
		p.Delete(event.DeleteEvent{}),
		p.Generic(event.GenericEvent{}),
	}
}

var (
	all  = [4]bool{true, true, true, true}
	none = [4]bool{}
)

func TestAnd(t *testing.T) {
	assert.Equal(t, all, accepts(predicate.And[client.Object](accept, accept)))
	assert.Equal(t, none, accepts(predicate.And[client.Object](accept, reject)))
	assert.Equal(t, all, accepts(predicate.And[client.Object]()), "an empty And accepts")
}

func TestOr(t *testing.T) {
	assert.Equal(t, all, accepts(predicate.Or[client.Object](reject, accept)))
	assert.Equal(t, none, accepts(predicate.Or[client.Object](reject, reject)))
	assert.Equal(t, none, accepts(predicate.Or[client.Object]()), "an empty Or rejects")
}

func TestNot(t *testing.T) {
	assert.Equal(t, none, accepts(predicate.Not[client.Object](accept)))
	assert.Equal(t, all, accepts(predicate.Not[client.Object](reject)))
}

func TestLabelSelectorPredicate(t *testing.T) {
	p, err := predicate.LabelSelectorPredicate(metav1.LabelSelector{MatchLabels: map[string]string{"app": "a"}})
	assert.NoError(t, err)

	assert.True(t, p.Create(event.CreateEvent{Object: metadata(nil)}))
	assert.False(t, p.Create(event.CreateEvent{Object: metadata(relabel)}))

	_, err = predicate.LabelSelectorPredicate(metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: "Bogus"}}})
	assert.Error(t, err)
}

func TestTypedPredicatesOverMetadataObjects(t *testing.T) {
	p := predicate.And[*metav1.PartialObjectMetadata](
		predicate.TypedGenerationChangedPredicate[*metav1.PartialObjectMetadata]{},
		predicate.NewTypedPredicateFuncs(func(o *metav1.PartialObjectMetadata) bool { return o.GetName() == "a" }),
	)

	assert.True(t, p.Update(event.TypedUpdateEvent[*metav1.PartialObjectMetadata]{ObjectOld: metadata(nil), ObjectNew: metadata(bumpGeneration)}))
	assert.False(t, p.Update(event.TypedUpdateEvent[*metav1.PartialObjectMetadata]{ObjectOld: metadata(nil), ObjectNew: metadata(relabel)}))
}
