package v1alpha1

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestIsForeignTableGroup(t *testing.T) {
	obj := &TableGroup{ObjectMeta: metav1.ObjectMeta{
		Annotations: map[string]string{AnnotationForeignTableGroup: "true"},
	}}
	if !IsForeignTableGroup(obj) {
		t.Error("a TableGroup annotated true is not foreign")
	}
	if IsForeignTableGroup(&TableGroup{}) {
		t.Error("a TableGroup with no annotations is foreign")
	}
	obj.Annotations[AnnotationForeignTableGroup] = "false"
	if IsForeignTableGroup(obj) {
		t.Error("a TableGroup annotated false is foreign")
	}
}
