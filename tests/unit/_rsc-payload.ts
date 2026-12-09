/**
 * Synthetic React Server Components (flight) payloads, shaped like what a
 * `'use cache'` function hands to cacheHandlers.set(): newline-separated
 * rows of `<hex id>:<tag><json>`, i.e. client references (`I`), hints
 * (`HL`), large text chunks (`T<hex len>,`) and element trees (`["$",...]`).
 * Used by the entry-format tests and scripts/bench-entry-format.mjs.
 */

const WORDS =
  "lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor incididunt ut labore et dolore magna aliqua".split(
    " "
  );

function sentence(i: number, n: number): string {
  let s = "";
  for (let k = 0; k < n; k++) s += (k ? " " : "") + WORDS[(i * 7 + k * 3) % WORDS.length];
  return s;
}

/** A flight payload of exactly `size` bytes (cut at the byte boundary). */
export function rscPayload(size: number): Buffer {
  const rows: string[] = [
    `0:{"P":null,"b":"build-${size}","p":"","c":["",""],"i":false,"f":[[["",{"children":["__PAGE__",{}]},"$undefined","$undefined",true]]],"m":"$undefined","G":["$1",[]],"s":false,"S":true}`,
    `1:I["(app-pages-browser)/./node_modules/next/dist/client/components/layout-router.js",["app-pages-internals","static/chunks/app-pages-internals.js"],""]`,
    `2:HL["/_next/static/css/app/layout.css?v=1733","style"]`,
  ];
  let bytes = rows.reduce((n, r) => n + Buffer.byteLength(r) + 1, 0);
  for (let i = 3; bytes < size; i++) {
    const id = i.toString(16);
    let row: string;
    switch (i % 5) {
      case 0:
        row = `${id}:I["(app-pages-browser)/./components/card-${i % 23}.tsx",["app/products/page","static/chunks/app/products/page-${(i % 23).toString(16)}.js"],"Card${i % 23}"]`;
        break;
      case 1: {
        const text = `${sentence(i, 24)} — €${(i * 1.37).toFixed(2)} ✓`;
        row = `${id}:T${Buffer.byteLength(text).toString(16)},${text}`;
        break;
      }
      default:
        row = `${id}:["$","article",null,{"className":"card card-${i % 7}","data-id":"p-${i}","children":[["$","h2",null,{"children":"Product ${i}"}],["$","p",null,{"className":"desc","children":"${sentence(i, 12)}"}],["$","$L${(i - (i % 5)).toString(16)}",null,{"href":"/products/${i}","price":${i * 3}}]]}]`;
    }
    rows.push(row);
    bytes += Buffer.byteLength(row) + 1;
  }
  return Buffer.from(rows.join("\n") + "\n").subarray(0, size);
}
