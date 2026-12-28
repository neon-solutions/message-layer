/**
 * What a search index needs besides the text itself. `search_text` leaves out what is over 200,000
 * characters: Postgres refuses a tsvector over 1 MB.
 */
export const textColumns = (body: string) => ({
  searchText: `search_text TSVECTOR NOT NULL GENERATED ALWAYS AS (to_tsvector('english', left(${body}, 200000))) STORED`,
  bodyHash: `body_hash TEXT NOT NULL GENERATED ALWAYS AS (md5(${body})) STORED`,
});

/** A tsquery for texts with any word of the parameter. */
export const ANY_WORD =
  "CAST(replace(CAST(plainto_tsquery('english', ?) AS TEXT), ' & ', ' | ') AS tsquery)";

/** A JSON array of the text around `q.terms`, up to three pieces. Empty if `d` has none of them. */
export const highlights = (body: string): string => `CAST(CASE WHEN d.search_text @@ q.terms THEN
  to_json(string_to_array(
    ts_headline('english', left(d.${body}, 200000), q.terms,
      'StartSel="", StopSel="", MaxFragments=3, MaxWords=16, MinWords=6, FragmentDelimiter=' || chr(30)),
    chr(30)))
  ELSE '[]' END AS TEXT)`;
