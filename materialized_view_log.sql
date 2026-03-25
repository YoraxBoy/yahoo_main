DO $$
DECLARE
    src_schema text := 'public';         -- sem dej schema zdrojové tabulky
    src_table  text := 'adj_close';      -- název zdrojové wide tabulky
    date_col   text := 'date';           -- název datumového sloupce

    mv_schema  text := 'public';      -- schema pro materialized view
    mv_name    text := 'adj_close_logret';

    cols text;
BEGIN
    EXECUTE format('CREATE SCHEMA IF NOT EXISTS %I', mv_schema);

    SELECT string_agg(
        format(
            'CASE
                WHEN %1$I IS NOT NULL
                 AND LAG(%1$I) OVER (ORDER BY %2$I) IS NOT NULL
                 AND %1$I > 0
                 AND LAG(%1$I) OVER (ORDER BY %2$I) > 0
                THEN LN((%1$I)::double precision /
                        (LAG(%1$I) OVER (ORDER BY %2$I))::double precision)
                ELSE NULL
             END AS %3$I',
            column_name,
            date_col,
            column_name || '_log_return'
        ),
        E',\n    ' ORDER BY ordinal_position
    )
    INTO cols
    FROM information_schema.columns
    WHERE table_schema = src_schema
      AND table_name   = src_table
      AND column_name <> date_col
      AND data_type IN (
            'smallint',
            'integer',
            'bigint',
            'numeric',
            'real',
            'double precision'
      );

    IF cols IS NULL THEN
        RAISE EXCEPTION
            'Nebyl nalezen žádný numerický tickerový sloupec v %.%',
            src_schema, src_table;
    END IF;

    EXECUTE format(
        'DROP MATERIALIZED VIEW IF EXISTS %I.%I',
        mv_schema, mv_name
    );

    EXECUTE format(
        'CREATE MATERIALIZED VIEW %I.%I AS
         SELECT %I,
                %s
         FROM %I.%I',
        mv_schema,
        mv_name,
        date_col,
        cols,
        src_schema,
        src_table
    );

    EXECUTE format(
        'CREATE UNIQUE INDEX %I ON %I.%I (%I)',
        mv_name || '_uq',
        mv_schema,
        mv_name,
        date_col
    );
END $$;