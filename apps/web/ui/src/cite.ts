// Trợ lý vẫn phải trích mã nguồn trong câu trả lời: server dựa vào đó kiểm từng con số có lấy từ kết quả tool không
// (agent/grounding.py). Giao diện không hiện các mã này cho người dùng.
const CITE = /[ \t]*\[(?:uid|triple|metric|ops|ref):[0-9a-f]{32}\]/g;
const PARTIAL = /[ \t]*\[(?:u|t|m|o|r)[a-z]*(?::[0-9a-f]*)?$/;

/** Bỏ mã trích dẫn khỏi câu trả lời. draft: bản nháp đang viết, bỏ cả mã còn dở ở cuối. */
export const stripCites = (text: string, draft = false) => {
  const out = text.replace(CITE, "");
  return draft ? out.replace(PARTIAL, "") : out;
};
