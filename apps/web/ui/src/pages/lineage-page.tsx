// Dòng dữ liệu toàn hệ: mọi đường dẫn nguồn -> landing -> silver -> gold / pre-train / ontology -> trang app, kèm job và cấu hình.
import { LineageAll } from "../lineage";
import { Page } from "../ui";

export function LineagePage() {
  return <Page title="Dòng dữ liệu" lead="Dữ liệu đi qua những chặng nào, mỗi chặng chạy bằng job nào, cấu hình ở đâu, lần chạy gần nhất ra sao.">
    <section className="panel"><LineageAll /></section>
  </Page>;
}
