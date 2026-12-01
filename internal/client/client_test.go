package client

import "testing"

func TestParse(t *testing.T) {
	c, err := Parse("2=127.0.0.1:2,1=127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	if c.Spec() != "1=127.0.0.1:1,2=127.0.0.1:2" {
		t.Fatalf("spec %s", c.Spec())
	}
	if _, err := Parse(""); err == nil {
		t.Fatal("empty spec accepted")
	}
	if _, err := Parse("1="); err == nil {
		t.Fatal("missing address accepted")
	}
	if _, err := Parse("0=127.0.0.1:1"); err == nil {
		t.Fatal("id 0 accepted")
	}
	if _, err := Parse("1=127.0.0.1:1,1=127.0.0.1:2"); err == nil {
		t.Fatal("duplicate id accepted")
	}
}
