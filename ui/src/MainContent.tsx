import Pagination from "./components/Pagination";
import Table from "./components/Table";
import type { RowData } from "./types/api";

type Props = {
  rows: RowData[];
  offset: number;
  limit: number;
  setOffset: React.Dispatch<React.SetStateAction<number>>;
  setLimit: React.Dispatch<React.SetStateAction<number>>;
};

const MainContent = ({ rows, offset, limit, setOffset, setLimit }: Props) => {
  return (
    <div className="flex flex-col w-screen h-fit gap-6 items-center p-10">
      <Table rows={rows} />
      <Pagination offset={offset} limit={limit} setOffset={setOffset} setLimit={setLimit} />
    </div>
  );
};

export default MainContent;
