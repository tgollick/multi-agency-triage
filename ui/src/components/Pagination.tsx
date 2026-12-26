type Props = {
  offset: number;
  limit: number;
  setOffset: React.Dispatch<React.SetStateAction<number>>;
  setLimit: React.Dispatch<React.SetStateAction<number>>;
};

const Pagination = ({ offset, limit, setOffset }: Props) => {
  const currentPage = Math.floor(offset / limit) + 1;

  const pages = Array.from({ length: 10 }, (_, i) => currentPage + i);

  const handlePageChange = (page: number) => {
    setOffset((page - 1) * limit);
  };

  return (
    <div className="flex items-center gap-2">
      <button disabled={currentPage === 1} onClick={() => handlePageChange(currentPage - 1)}>
        Previous
      </button>

      {pages.map((page) => (
        <button
          key={page}
          onClick={() => handlePageChange(page)}
          className={`px-3 py-2 rounded-md ${
            page === currentPage ? "bg-blue-600 text-white" : "bg-gray-200 hover:bg-gray-300"
          }`}
        >
          {page}
        </button>
      ))}

      <button onClick={() => handlePageChange(currentPage + 10)}>Next</button>
    </div>
  );
};

export default Pagination;
