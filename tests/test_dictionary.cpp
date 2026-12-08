// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Yoav Bendor

// Arrow dictionary-encoded columns, written over three batches (three row groups):
//   cat    dict<uint16, utf8>   nullable; batch 0 and batches 1-2 use different dictionaries
//   k      dict<int8, utf8>     REQUIRED
//   n      uint64               control column
//   s      struct (nullable) { b: dict<uint32, binary> nullable }
// tests/check_dictionary.py reads the file back and checks every value, the encodings and the
// statistics. This program also checks the refusals: an out-of-range index is an error (and the
// writer stays usable), and dictionaries of non-string / non-binary values are unsupported.

#include "nanoarrow2parquet/nanoarrow2parquet.h"

#include <nanoarrow/nanoarrow.h>

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>

namespace {

constexpr int kBatchRows[3] = {8, 6, 6};
constexpr int kBatchOffset[3] = {0, 8, 14};
const char* const kCatDictBatch0[] = {"Sync", "Follow_Up", "Pdelay_Req"};
const char* const kCatDictBatch1[] = {"a", "b"};
const char* const kKeyDict[] = {"x", "yy", "zzz"};
const std::string kBinDict[] = {std::string("\x00\x01", 2), "hello", "w\xc3\xb6rld"};

void append_str(ArrowArray* a, const char* s) {
    ArrowStringView v{s, static_cast<int64_t>(std::strlen(s))};
    ArrowArrayAppendString(a, v);
}

void append_bin(ArrowArray* a, const std::string& s) {
    ArrowBufferView v;
    v.data.data = s.data();
    v.size_bytes = static_cast<int64_t>(s.size());
    ArrowArrayAppendBytes(a, v);
}

// dict<index, value>: the index type and the value type (the values go in schema->dictionary).
void set_dictionary_type(ArrowSchema* s, ArrowType index, ArrowType value) {
    ArrowSchemaSetType(s, index);
    ArrowSchemaAllocateDictionary(s);
    ArrowSchemaInit(s->dictionary);  // allocated but not initialized
    ArrowSchemaSetType(s->dictionary, value);
}

void build_schema(ArrowSchema* schema) {
    ArrowSchemaInit(schema);
    ArrowSchemaSetTypeStruct(schema, 4);
    ArrowSchema* cat = schema->children[0];
    ArrowSchema* k = schema->children[1];
    ArrowSchema* n = schema->children[2];
    ArrowSchema* s = schema->children[3];
    set_dictionary_type(cat, NANOARROW_TYPE_UINT16, NANOARROW_TYPE_STRING);
    ArrowSchemaSetName(cat, "cat");
    cat->flags = ARROW_FLAG_NULLABLE;
    set_dictionary_type(k, NANOARROW_TYPE_INT8, NANOARROW_TYPE_STRING);
    ArrowSchemaSetName(k, "k");
    k->flags = 0;
    ArrowSchemaSetType(n, NANOARROW_TYPE_UINT64);
    ArrowSchemaSetName(n, "n");
    n->flags = 0;
    ArrowSchemaSetTypeStruct(s, 1);
    ArrowSchemaSetName(s, "s");
    s->flags = ARROW_FLAG_NULLABLE;
    set_dictionary_type(s->children[0], NANOARROW_TYPE_UINT32, NANOARROW_TYPE_BINARY);
    ArrowSchemaSetName(s->children[0], "b");
    s->children[0]->flags = ARROW_FLAG_NULLABLE;
}

// Fill one batch: the dictionaries (cat's differs between batch 0 and batches 1-2), then the rows.
void fill_batch(int b, ArrowArray* array) {
    ArrowArray* cat = array->children[0];
    ArrowArray* k = array->children[1];
    ArrowArray* n = array->children[2];
    ArrowArray* s = array->children[3];
    ArrowArray* sb = s->children[0];

    if (b == 0) {
        for (const char* v : kCatDictBatch0) append_str(cat->dictionary, v);
    } else {
        for (const char* v : kCatDictBatch1) append_str(cat->dictionary, v);
    }
    for (const char* v : kKeyDict) append_str(k->dictionary, v);
    for (const std::string& v : kBinDict) append_bin(sb->dictionary, v);

    for (int i = 0; i < kBatchRows[b]; ++i) {
        // cat
        if (b == 0 ? (i % 4 == 3) : (i % 3 == 2)) {
            ArrowArrayAppendNull(cat, 1);
        } else {
            ArrowArrayAppendUInt(cat, b == 0 ? (i % 3) : (i % 2));
        }
        // k (REQUIRED)
        ArrowArrayAppendInt(k, (i + b) % 3);
        // n
        ArrowArrayAppendUInt(n, static_cast<uint64_t>((kBatchOffset[b] + i) * 10));
        // s: a null struct on every fifth row, and its b is null on every third row
        if (i % 5 == 4) {
            ArrowArrayAppendNull(s, 1);
        } else {
            if (i % 3 == 0) ArrowArrayAppendNull(sb, 1);
            else ArrowArrayAppendUInt(sb, (i + b) % 3);
            ArrowArrayFinishElement(s);
        }
        ArrowArrayFinishElement(array);
    }
}

int check_ok(int rc, const char* what) {
    if (rc != NANOARROW_OK) {
        std::fprintf(stderr, "building %s failed (%d)\n", what, rc);
        return 0;
    }
    return 1;
}

// Out-of-range index: the batch is refused, the writer stays usable and closes cleanly.
int check_out_of_range(const std::string& path) {
    ArrowSchema schema;
    ArrowArray bad, good;
    ArrowSchemaInit(&schema);
    ArrowSchemaSetTypeStruct(&schema, 1);
    set_dictionary_type(schema.children[0], NANOARROW_TYPE_UINT16, NANOARROW_TYPE_STRING);
    ArrowSchemaSetName(schema.children[0], "c");
    schema.children[0]->flags = 0;

    auto make = [&](ArrowArray* a, std::uint16_t index) -> bool {
        if (!check_ok(ArrowArrayInitFromSchema(a, &schema, nullptr), "oob array")) return false;
        if (!check_ok(ArrowArrayStartAppending(a), "oob start")) return false;
        append_str(a->children[0]->dictionary, "p");
        append_str(a->children[0]->dictionary, "q");
        ArrowArrayAppendUInt(a->children[0], index);
        ArrowArrayFinishElement(a);
        return check_ok(ArrowArrayFinishBuildingDefault(a, nullptr), "oob finish");
    };

    if (!make(&bad, 5)) return 0;
    if (!make(&good, 1)) return 0;

    N2PWriter* w = nullptr;
    if (n2p_writer_open(&w, path.c_str()) != N2P_OK) { std::fprintf(stderr, "open failed\n"); return 0; }
    const int rc_bad = n2p_writer_write_batch(w, &schema, &bad);
    if (rc_bad == N2P_OK) {
        std::fprintf(stderr, "out-of-range index was accepted\n");
        return 0;
    }
    std::printf("out-of-range index refused: %s\n", n2p_writer_last_error(w));
    const int rc_good = n2p_writer_write_batch(w, &schema, &good);
    const int rc_close = n2p_writer_close(w);
    ArrowArrayRelease(&bad);
    ArrowArrayRelease(&good);
    ArrowSchemaRelease(&schema);
    if (rc_good != N2P_OK || rc_close != N2P_OK) {
        std::fprintf(stderr, "writer unusable after refused batch (write %d, close %d)\n", rc_good, rc_close);
        return 0;
    }
    return 1;
}

// dict<uint16, int32>: refused as unsupported, never written.
int check_unsupported_values(const std::string& path) {
    ArrowSchema schema;
    ArrowArray array;
    ArrowSchemaInit(&schema);
    ArrowSchemaSetTypeStruct(&schema, 1);
    set_dictionary_type(schema.children[0], NANOARROW_TYPE_UINT16, NANOARROW_TYPE_INT32);
    ArrowSchemaSetName(schema.children[0], "c");
    schema.children[0]->flags = 0;
    if (!check_ok(ArrowArrayInitFromSchema(&array, &schema, nullptr), "int dict array")) return 0;
    if (!check_ok(ArrowArrayStartAppending(&array), "int dict start")) return 0;
    ArrowArrayAppendInt(array.children[0]->dictionary, 7);
    ArrowArrayAppendUInt(array.children[0], 0);
    ArrowArrayFinishElement(&array);
    if (!check_ok(ArrowArrayFinishBuildingDefault(&array, nullptr), "int dict finish")) return 0;

    char err[256] = {0};
    const int rc = n2p_write_file(path.c_str(), &schema, &array, err, sizeof err);
    ArrowArrayRelease(&array);
    ArrowSchemaRelease(&schema);
    if (rc != N2P_UNSUPPORTED_TYPE) {
        std::fprintf(stderr, "dict<uint16,int32> expected N2P_UNSUPPORTED_TYPE, got %d\n", rc);
        return 0;
    }
    std::printf("unsupported dictionary refused: %s\n", err);
    return 1;
}

}  // namespace

int main(int argc, char** argv) {
    const std::string path = (argc > 1) ? argv[1] : "n2p_dictionary.parquet";

    ArrowSchema schema;
    build_schema(&schema);
    int failed = 0;
    {
        N2PWriter* w = nullptr;
        if (n2p_writer_open(&w, path.c_str()) != N2P_OK) return 2;
        for (int b = 0; b < 3; ++b) {
            ArrowArray array;
            if (!check_ok(ArrowArrayInitFromSchema(&array, &schema, nullptr), "batch array")) return 2;
            if (!check_ok(ArrowArrayStartAppending(&array), "batch start")) return 2;
            fill_batch(b, &array);
            if (!check_ok(ArrowArrayFinishBuildingDefault(&array, nullptr), "batch finish")) return 2;
            const int rc = n2p_writer_write_batch(w, &schema, &array);
            ArrowArrayRelease(&array);
            if (rc != N2P_OK) {
                std::fprintf(stderr, "dictionary write failed on batch %d: %s\n", b, n2p_writer_last_error(w));
                failed = 1;
                break;
            }
        }
        const int rc = n2p_writer_close(w);
        if (rc != N2P_OK) failed = 1;
    }
    ArrowSchemaRelease(&schema);
    if (failed) return 1;
    std::printf("wrote %s (3 batches: dictionary cat, k, struct leaf b)\n", path.c_str());

    if (!check_out_of_range(path + ".oob.parquet")) return 1;
    if (!check_unsupported_values(path + ".unsupported.parquet")) return 1;
    return 0;
}
