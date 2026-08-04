exports.up = (pgm) => {
  const engineerPassword =
    process.env.MART_READER_ENGINEER_PASSWORD || "mart_reader_engineer_pw";
  const viewerPassword =
    process.env.MART_READER_VIEWER_PASSWORD || "mart_reader_viewer_pw";

  pgm.sql(
    `CREATE ROLE mart_reader_engineer LOGIN PASSWORD '${engineerPassword}'`
  );
  pgm.sql(`CREATE ROLE mart_reader_viewer LOGIN PASSWORD '${viewerPassword}'`);

  pgm.sql("GRANT USAGE ON SCHEMA mart TO mart_reader_engineer");
  pgm.sql(
    "GRANT SELECT ON mart.fact_purchase, mart.dim_product TO mart_reader_engineer"
  );

  pgm.sql("GRANT USAGE ON SCHEMA mart TO mart_reader_viewer");
  pgm.sql("GRANT SELECT ON mart.dim_product TO mart_reader_viewer");
};

exports.down = (pgm) => {
  pgm.sql("DROP OWNED BY mart_reader_engineer");
  pgm.sql("DROP OWNED BY mart_reader_viewer");
  pgm.sql("DROP ROLE IF EXISTS mart_reader_engineer");
  pgm.sql("DROP ROLE IF EXISTS mart_reader_viewer");
};
