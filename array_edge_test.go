package pq

import (
	"context"
	"database/sql/driver"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/lib/pq/internal/pqtest"
)

type taskEdgeByteAlias []byte

func sameEdgeFloat64Slice(got, want Float64Array) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if math.IsNaN(want[i]) {
			if !math.IsNaN(got[i]) {
				return false
			}
			continue
		}
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestArrayEdgeEncoding(t *testing.T) {
	byteAliasWant, err := ByteaArray([][]byte{{0x01, 0x02}, {0x03, 0x04}}).Value()
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name  string
		value driver.Valuer
		want  string
	}{
		{"empty group at start", GenericArray{[][]int{{}, {1}, {2}}}, `{{},{1},{2}}`},
		{"empty group in middle", GenericArray{[][]int{{1}, {}, {2}}}, `{{1},{},{2}}`},
		{"empty group at end", GenericArray{[][]int{{1}, {2}, {}}}, `{{1},{2},{}}`},
		{"single empty group", GenericArray{[][]int{{}}}, `{{}}`},
		{"two empty groups", GenericArray{[][]int{{}, {}}}, `{{},{}}`},
		{"named byte slice alias", GenericArray{[]taskEdgeByteAlias{{0x01, 0x02}, {0x03, 0x04}}}, byteAliasWant.(string)},
		{"float64 special values", Float64Array{1, math.Inf(1), math.NaN(), math.Inf(-1), 2}, `{1,Infinity,NaN,-Infinity,2}`},
		{"float32 special values", Float32Array{1, float32(math.Inf(1)), float32(math.NaN()), float32(math.Inf(-1)), 2}, `{1,Infinity,NaN,-Infinity,2}`},
		{"generic float64 special values", GenericArray{[]float64{1, math.Inf(1), math.NaN(), math.Inf(-1), 2}}, `{1,Infinity,NaN,-Infinity,2}`},
		{"ordinary integers unchanged", Int64Array{1, 2, 3}, `{1,2,3}`},
		{"ordinary strings unchanged", StringArray{"a", `b"c`, "d,e"}, `{"a","b\"c","d,e"}`},
		{"NULL unchanged", GenericArray{[]*int{nil, new(int)}}, `{NULL,0}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.value.Value()
			if err != nil {
				t.Fatalf("Value returned error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("encoded array mismatch\nhave: %q\nwant: %q", got, tt.want)
			}
		})
	}
}

func TestArrayEdgeFloatEncodingScalar(t *testing.T) {
	tests := []struct {
		value any
		want  string
	}{
		{math.Inf(1), "Infinity"},
		{math.Inf(-1), "-Infinity"},
		{math.NaN(), "NaN"},
		{float32(math.Inf(1)), "Infinity"},
		{float32(math.Inf(-1)), "-Infinity"},
		{float32(math.NaN()), "NaN"},
		{1.25, "1.25"},
	}

	for _, tt := range tests {
		got, err := encode(tt.value, 0)
		if err != nil {
			t.Fatalf("encode(%T): %v", tt.value, err)
		}
		if string(got) != tt.want {
			t.Fatalf("encode(%T) = %q, want %q", tt.value, got, tt.want)
		}
	}
}

func TestArrayEdgeValueErrorIncludesIndex(t *testing.T) {
	t.Run("one-dimensional", func(t *testing.T) {
		value := GenericArray{[]any{int64(1), "ok", make(chan int)}}
		_, err := value.Value()
		if err == nil {
			t.Fatal("expected encoding error")
		}
		if !strings.Contains(err.Error(), "array element index 2") {
			t.Fatalf("error does not identify index 2: %v", err)
		}
	})

	t.Run("nested path", func(t *testing.T) {
		value := GenericArray{[][]any{{int64(1)}, {int64(2), make(chan int)}}}
		_, err := value.Value()
		if err == nil {
			t.Fatal("expected encoding error")
		}
		want := "pq: array element index 1: pq: array element index 1: unsupported type chan int, a chan"
		if err.Error() != want {
			t.Fatalf("wrong indexed error\nhave: %q\nwant: %q", err.Error(), want)
		}
	})
}

func TestArrayEdgeDatabaseRoundTrip(t *testing.T) {
	db := pqtest.MustDB(t)
	ctx := context.Background()
	const table = "pq_array_edge_regression"

	if _, err := db.ExecContext(ctx, `drop table if exists `+table); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), `drop table if exists `+table) })
	if _, err := db.ExecContext(ctx, `create table `+table+` (
		id integer primary key,
		tags text[],
		values float8[],
		blobs bytea[]
	)`); err != nil {
		t.Fatal(err)
	}

	wantTags := StringArray{"a", "", "b"}
	wantFloats := Float64Array{1, math.Inf(1), math.NaN(), math.Inf(-1), 2}
	wantBlobs := ByteaArray{{}, {0x01, 0x02}, {0xff}}
	if _, err := db.ExecContext(ctx, `insert into `+table+` (id, tags, values, blobs) values ($1, $2, $3, $4)`,
		1, wantTags, wantFloats, wantBlobs,
	); err != nil {
		t.Fatalf("insert standard edge row: %v", err)
	}

	wantAliases := []taskEdgeByteAlias{{}, {0x01, 0x02, 0x03}, {0xff}}
	if _, err := db.ExecContext(ctx, `insert into `+table+` (id, blobs) values ($1, $2)`,
		2, Array(wantAliases),
	); err != nil {
		t.Fatalf("insert byte alias row: %v", err)
	}

	var gotTags StringArray
	var gotFloats Float64Array
	var gotBlobs ByteaArray
	err := db.QueryRowContext(ctx, `select tags, values, blobs from `+table+` where id = 1`).
		Scan(&gotTags, &gotFloats, &gotBlobs)
	if err != nil {
		t.Fatalf("scan standard edge row: %v", err)
	}
	if !reflect.DeepEqual(gotTags, wantTags) {
		t.Errorf("tags mismatch\nhave: %#v\nwant: %#v", gotTags, wantTags)
	}
	if !sameEdgeFloat64Slice(gotFloats, wantFloats) {
		t.Errorf("floats mismatch\nhave: %#v\nwant: %#v", gotFloats, wantFloats)
	}
	if !reflect.DeepEqual(gotBlobs, wantBlobs) {
		t.Errorf("bytea mismatch\nhave: %#v\nwant: %#v", gotBlobs, wantBlobs)
	}

	var gotStandardBlobs ByteaArray
	if err := db.QueryRowContext(ctx, `select blobs from `+table+` where id = 2`).
		Scan(&gotStandardBlobs); err != nil {
		t.Fatalf("scan alias row as ByteaArray: %v", err)
	}
	wantAliasBlobs := ByteaArray{{}, {0x01, 0x02, 0x03}, {0xff}}
	if !reflect.DeepEqual(gotStandardBlobs, wantAliasBlobs) {
		t.Errorf("alias bytea mismatch\nhave: %#v\nwant: %#v", gotStandardBlobs, wantAliasBlobs)
	}

	var gotAliases []taskEdgeByteAlias
	if err := db.QueryRowContext(ctx, `select blobs from `+table+` where id = 2`).
		Scan(Array(&gotAliases)); err != nil {
		t.Fatalf("scan alias row as named slice: %v", err)
	}
	if !reflect.DeepEqual(gotAliases, wantAliases) {
		t.Errorf("named alias roundtrip mismatch\nhave: %#v\nwant: %#v", gotAliases, wantAliases)
	}

	for _, tc := range []struct {
		name  string
		in    float64
		check func(float64) bool
	}{
		{"positive infinity", math.Inf(1), func(v float64) bool { return math.IsInf(v, 1) }},
		{"negative infinity", math.Inf(-1), func(v float64) bool { return math.IsInf(v, -1) }},
		{"NaN", math.NaN(), math.IsNaN},
	} {
		t.Run("scalar "+tc.name, func(t *testing.T) {
			var got float64
			if err := db.QueryRowContext(ctx, `select $1::float8`, tc.in).Scan(&got); err != nil {
				t.Fatalf("scalar roundtrip: %v", err)
			}
			if !tc.check(got) {
				t.Fatalf("scalar value mismatch: %v", got)
			}
		})
	}
}

func TestArrayEdgeBadElementRollsBackBatch(t *testing.T) {
	db := pqtest.MustDB(t)
	ctx := context.Background()
	const table = "pq_array_edge_atomic"

	if _, err := db.ExecContext(ctx, `drop table if exists `+table); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), `drop table if exists `+table) })
	if _, err := db.ExecContext(ctx, `create table `+table+` (id integer primary key, payload text)`); err != nil {
		t.Fatal(err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `insert into `+table+` (id, payload) values ($1, $2)`, 1, "good"); err != nil {
		t.Fatalf("good row in batch failed: %v", err)
	}

	bad := Array([]any{"good element", make(chan int)})
	_, err = tx.ExecContext(ctx, `insert into `+table+` (id, payload) values ($1, $2)`, 2, bad)
	if err == nil {
		t.Fatal("expected indexed encoding failure")
	}
	if !strings.Contains(err.Error(), "index 1") {
		t.Fatalf("error missing element index: %v", err)
	}

	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	var count int
	if err := db.QueryRowContext(ctx, `select count(*) from `+table).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("whole batch was not rolled back; count=%d", count)
	}
}

func TestArrayEdgeEmptyPositionsDatabaseRoundTrip(t *testing.T) {
	db := pqtest.MustDB(t)
	ctx := context.Background()
	const table = "pq_array_edge_empty_positions"

	if _, err := db.ExecContext(ctx, `drop table if exists `+table); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), `drop table if exists `+table) })
	if _, err := db.ExecContext(ctx, `create table `+table+` (
		id integer primary key,
		blobs bytea[],
		texts text[]
	)`); err != nil {
		t.Fatal(err)
	}

	blobCases := []ByteaArray{
		{{}, {0x01}, {0x02}},
		{{0x01}, {}, {0x02}},
		{{0x01}, {0x02}, {}},
	}
	textCases := []StringArray{
		{"", "a", "b"},
		{"a", "", "b"},
		{"a", "b", ""},
	}
	for i := range blobCases {
		if _, err := db.ExecContext(ctx, `insert into `+table+` (id, blobs, texts) values ($1, $2, $3)`,
			i+1, blobCases[i], textCases[i],
		); err != nil {
			t.Fatalf("insert position case %d: %v", i, err)
		}
	}

	for i := range blobCases {
		var gotBlobs ByteaArray
		var gotTexts StringArray
		if err := db.QueryRowContext(ctx, `select blobs, texts from `+table+` where id = $1`, i+1).
			Scan(&gotBlobs, &gotTexts); err != nil {
			t.Fatalf("scan position case %d: %v", i, err)
		}
		if !reflect.DeepEqual(gotBlobs, blobCases[i]) {
			t.Errorf("blob position %d mismatch\nhave: %#v\nwant: %#v", i, gotBlobs, blobCases[i])
		}
		if !reflect.DeepEqual(gotTexts, textCases[i]) {
			t.Errorf("text position %d mismatch\nhave: %#v\nwant: %#v", i, gotTexts, textCases[i])
		}
	}
}

func TestArrayEdgeTenThousandShapes(t *testing.T) {
	for i := 0; i < 10000; i++ {
		position := i % 3
		groups := [][]int{{10 + i}, {20 + i}}
		switch position {
		case 0:
			groups = append([][]int{{}}, groups...)
		case 1:
			groups = append(groups[:1], append([][]int{{}}, groups[1:]...)...)
		case 2:
			groups = append(groups, []int{})
		}

		value := GenericArray{groups}
		encoded, err := value.Value()
		if err != nil {
			t.Fatalf("iteration %d: %v", i, err)
		}
		wantEmpty := []string{`{{},{`, `{},{`, `{}}`}[position]
		if !strings.Contains(encoded.(string), wantEmpty) {
			t.Fatalf("iteration %d position %d encoded %q does not contain %q", i, position, encoded, wantEmpty)
		}
	}
}

func BenchmarkArrayEdgeEncoding(b *testing.B) {
	samples := make([]driver.Valuer, 0, 10000)
	for i := 0; i < 10000; i++ {
		switch i % 5 {
		case 0:
			samples = append(samples, GenericArray{[][]int{{}, {i}, {}}})
		case 1:
			samples = append(samples, GenericArray{[]taskEdgeByteAlias{{byte(i), 1}, {2, 3}}})
		case 2:
			samples = append(samples, Float64Array{float64(i), math.Inf(1), math.NaN()})
		case 3:
			samples = append(samples, Int64Array{int64(i), 2, 3})
		default:
			samples = append(samples, StringArray{"tag", "group", "value"})
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, sample := range samples {
			if _, err := sample.Value(); err != nil {
				b.Fatal(err)
			}
		}
	}
}
