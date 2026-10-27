import { test } from "node:test";
import assert from "node:assert/strict";
import { align, rowsOf } from "./data.ts";

test("sparse series are aligned by timestamp, preserving gaps and nonfinite values", () => {
  assert.deepEqual(align([
    { metric: {}, values: [[1,"3"], [3,"NaN"], [4,"+Inf"]] },
    { metric: {}, values: [[2,"4"], [3,"-Inf"], [4,"5"]] },
  ]), [[1,2,3,4], [3,null,null,null], [null,4,null,5]]);
});
test("scalar and string responses are displayed without assuming vector shape", () => {
  assert.deepEqual(rowsOf({ resultType: "scalar", result: [123, "7"] }), [{ metric: {}, value: [123,"7"] }]);
  assert.deepEqual(rowsOf({ resultType: "string", result: [123, "<script>"] }), [{ metric: {}, value: [123,"<script>"] }]);
  assert.deepEqual(rowsOf({ resultType: "vector", result: [] }), []);
});
