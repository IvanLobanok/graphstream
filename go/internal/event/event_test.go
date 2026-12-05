package event

import "testing"

func TestNames(t *testing.T) {
	var names Names
	if names.Intern("a") != 0 || names.Intern("b") != 1 || names.Intern("a") != 0 || names.Name(1) != "b" || names.Len() != 2 {
		t.Fatal("unstable dictionary")
	}
}
