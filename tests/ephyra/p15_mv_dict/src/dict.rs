//! Dictionaries: lookups against a LEFT JOIN oracle, hierarchy, JOIN with the dictionary, reload.
use crate::gen::*;
use crate::{db, Ctx, Stats, Stop};
use std::collections::BTreeMap;

fn kcols(d: &DictCase) -> Vec<(String, &'static str)> {
    if d.ip() {
        vec![("prefix".into(), "String")]
    } else if d.simple() {
        vec![("k".into(), "UInt64")]
    } else {
        d.ktypes.iter().enumerate().map(|(i, &t)| (format!("k{i}"), KTYPES[t as usize])).collect()
    }
}

fn layout_sql(d: &DictCase) -> String {
    let name = LAYOUTS[d.layout as usize].to_uppercase();
    let p = d.lparam;
    let shards = [1, 2, 4, 1][p as usize % 4];
    match LAYOUTS[d.layout as usize] {
        // MAX_ARRAY_SIZE 1000 is too small for the bulk keys (up to 21000)
        "flat" => if p % 2 == 0 || d.bulk { "FLAT()".into() } else { "FLAT(INITIAL_ARRAY_SIZE 4 MAX_ARRAY_SIZE 1000)".into() },
        "hashed" | "sparse_hashed" | "hashed_array" | "complex_key_hashed" | "complex_key_sparse_hashed" | "complex_key_hashed_array" => {
            format!("{name}(SHARDS {shards})")
        }
        "range_hashed" | "complex_key_range_hashed" => format!("{name}(RANGE_LOOKUP_STRATEGY '{}')", if p % 2 == 0 { "min" } else { "max" }),
        "ip_trie" => if p % 2 == 0 { "IP_TRIE()".into() } else { "IP_TRIE(ACCESS_TO_KEY_FROM_ATTRIBUTES 1)".into() },
        "cache" | "complex_key_cache" => format!("{name}(SIZE_IN_CELLS {})", [2, 16, 1024, 4][p as usize % 4]),
        _ => format!("{name}()"),
    }
}

fn row_sql(d: &DictCase, r: &DRow) -> String {
    let mut v = vec![r.rid.to_string()];
    if d.ip() {
        v.push(chdriver::lit(&format!("{}/{}", ip_text(d.v6(), ip_val(d.v6(), &r.key)), r.key[2])));
    } else {
        for (i, &t) in d.ktypes.iter().enumerate() {
            v.push(klit(if d.simple() { 0 } else { t }, r.key[i]));
        }
    }
    if d.hier {
        v.push(r.parent.to_string());
    }
    for (a, &x) in d.attrs.iter().zip(&r.vals) {
        v.push(alit(a.ty, x));
    }
    if d.range() {
        v.push(rlit(d.rtype, r.lo));
        v.push(r.hi.map(|h| rlit(d.rtype, h)).unwrap_or_else(|| "NULL".into()));
    }
    format!("({})", v.join(", "))
}

/// the source row a range lookup matches, by the documented `range_lookup_strategy` rules
fn range_match(d: &DictCase, rows: &[DRow], l: &Lookup) -> Option<u32> {
    let key = l.key.as_ref()?;
    let hi_eff = |r: &DRow| r.hi.unwrap_or(i64::MAX);
    let cands = rows.iter().filter(|r| &r.key == key && r.lo <= l.pt && l.pt <= hi_eff(r));
    let best = if d.lparam % 2 == 0 { cands.min_by_key(|r| (r.lo, hi_eff(r))) } else { cands.max_by_key(|r| (r.lo, hi_eff(r))) };
    best.map(|r| r.rid)
}

/// the source row a lookup matches when the oracle cannot join by key: range layouts, and ip_trie (the longest prefix
/// that contains the address, documented "the most specific one")
fn match_rid(d: &DictCase, rows: &[DRow], l: &Lookup) -> Option<u32> {
    if d.range() {
        return range_match(d, rows, l);
    }
    let key = l.key.as_ref()?;
    let v6 = d.v6();
    let a = ip_val(v6, key);
    rows.iter()
        .filter(|r| {
            let len = r.key[2] as u32;
            (a & ip_mask(v6, len)) == ip_val(v6, &r.key)
        })
        .max_by_key(|r| r.key[2])
        .map(|r| r.rid)
}

/// `dictGetHierarchy`: the key, then its ancestors; a parent `0` (the attribute's DEFAULT) ends the chain, an absent
/// parent is the last element
fn hierarchy(rows: &[DRow], k: i64) -> Vec<u64> {
    let par: BTreeMap<u64, u64> = rows.iter().map(|r| (r.key[0] as u64, r.parent)).collect();
    let mut out = Vec::new();
    let mut cur = k as u64;
    if !par.contains_key(&cur) {
        return out;
    }
    out.push(cur);
    while let Some(&p) = par.get(&cur) {
        if p == 0 || out.len() > 64 {
            break;
        }
        out.push(p);
        cur = p;
    }
    out
}

/// `dictGetDescendants(k, level)`: the keys at exactly depth `level` below `k` (documented example: level 2 of the
/// root gives the grandchildren only); level 0: all descendants
fn descendants(rows: &[DRow], k: u64, level: u32) -> Vec<u64> {
    let mut out = Vec::new();
    let mut front = vec![k];
    for depth in 1..=16u32 {
        let next: Vec<u64> = rows.iter().filter(|r| front.contains(&r.parent)).map(|r| r.key[0] as u64).collect();
        if next.is_empty() {
            break;
        }
        if level == 0 || depth == level {
            out.extend(&next);
        }
        front = next;
    }
    out.sort();
    out
}

/// the rows the dictionary sees: the source `WHERE` drops `rid % 3 = 0`
pub fn visible(d: &DictCase, rows: &[DRow]) -> Vec<DRow> {
    rows.iter().filter(|r| !d.src_where || r.rid % 3 != 0).cloned().collect()
}

fn q_rows(d: &DictCase, rows: &[DRow]) -> String {
    let rows = &visible(d, rows);
    let v: Vec<String> = d
        .lookups
        .iter()
        .enumerate()
        .map(|(qid, l)| {
            let mut v = vec![qid.to_string()];
            if d.ip() {
                v.push(chdriver::lit(&ip_text(d.v6(), ip_val(d.v6(), l.key.as_ref().unwrap()))));
                v.push(match_rid(d, rows, l).map(|x| x.to_string()).unwrap_or_else(|| "NULL".into()));
                for (a, &x) in d.attrs.iter().zip(&l.dflt) {
                    v.push(alit(a.ty, x));
                }
                return format!("({})", v.join(", "));
            }
            let zero: Vec<i64> = d.ktypes.iter().map(|_| 0).collect();
            let key = l.key.as_ref().unwrap_or(&zero);
            for (i, &t) in d.ktypes.iter().enumerate() {
                v.push(klit(if d.simple() { 0 } else { t }, key[i]));
            }
            if d.simple() {
                v.push(if l.key.is_some() { klit(0, key[0]) } else { "NULL".into() });
            }
            if d.range() {
                v.push(rlit(d.rtype, l.pt));
                v.push(match_rid(d, rows, l).map(|x| x.to_string()).unwrap_or_else(|| "NULL".into()));
            }
            for (a, &x) in d.attrs.iter().zip(&l.dflt) {
                v.push(alit(a.ty, x));
            }
            if d.hier {
                let h: Vec<String> = l.key.as_ref().map(|k| hierarchy(rows, k[0])).unwrap_or_default().iter().map(|x| x.to_string()).collect();
                v.push(format!("[{}]", h.join(", ")));
                let k = l.key.as_ref().map(|k| k[0] as u64).unwrap_or(0);
                for level in [0u32, 2] {
                    let x: Vec<String> = descendants(rows, k, level).iter().map(|x| x.to_string()).collect();
                    v.push(format!("[{}]", x.join(", ")));
                }
                // an ancestor candidate for dictIsIn: a key of the lookup's chain or another key
                let anc = if !h.is_empty() && l.pt % 2 == 0 { h[(l.pt as usize / 2) % h.len()].clone() } else { (l.pt + 1).to_string() };
                v.push(anc);
            }
            format!("({})", v.join(", "))
        })
        .collect();
    v.join(", ")
}

fn dict_cols(d: &DictCase) -> (Vec<String>, Vec<String>) {
    // (dictionary structure, source table columns without rid)
    let mut ds = Vec::new();
    let mut sc = Vec::new();
    for (n, t) in kcols(d) {
        ds.push(format!("{n} {t}"));
        sc.push(format!("{n} {t}"));
    }
    if d.hier {
        ds.push("p UInt64 DEFAULT 0 HIERARCHICAL".into());
        sc.push("p UInt64".into());
    }
    for (i, a) in d.attrs.iter().enumerate() {
        let t = ATYPES[a.ty as usize];
        ds.push(match a.default {
            // `DEFAULT []` is a syntax error (the parser of dictionary attributes rejects an empty array literal); the
            // type default is the same value
            Some(x) if alit(a.ty, x) != "[]" => format!("a{i} {t} DEFAULT {}", alit(a.ty, x)),
            Some(_) => format!("a{i} {t}"),
            None => format!("a{i} {t}"),
        });
        sc.push(format!("a{i} {t}"));
    }
    if d.range() {
        let r = RTYPES[d.rtype as usize];
        ds.push(format!("lo {r}"));
        ds.push(format!("hi Nullable({r})"));
        sc.push(format!("lo {r}"));
        sc.push(format!("hi Nullable({r})"));
    }
    (ds, sc)
}

fn ddl(d: &DictCase) -> Vec<String> {
    let db = db();
    let (ds, sc) = dict_cols(d);
    let eng = ["MergeTree ORDER BY rid", "Memory", "TinyLog"][d.src_engine as usize];
    let mut q_cols: Vec<String> = vec!["qid UInt32".into()];
    if d.ip() {
        q_cols.push(format!("ip {}", if d.v6() { "IPv6" } else { "IPv4" }));
        q_cols.push("erid Nullable(UInt32)".into());
    } else {
        q_cols.extend(kcols(d).iter().map(|(n, t)| format!("{n} {t}")));
    }
    if d.simple() {
        q_cols.push("kn Nullable(UInt64)".into());
    }
    if d.range() {
        q_cols.push(format!("pt {}", RTYPES[d.rtype as usize]));
        q_cols.push("erid Nullable(UInt32)".into());
    }
    for (i, a) in d.attrs.iter().enumerate() {
        q_cols.push(format!("dv{i} {}", ATYPES[a.ty as usize]));
    }
    if d.hier {
        q_cols.push("ehier Array(UInt64)".into());
        q_cols.push("edesc0 Array(UInt64)".into());
        q_cols.push("edesc2 Array(UInt64)".into());
        q_cols.push("anc UInt64".into());
    }
    let pk: Vec<String> = kcols(d).into_iter().map(|(n, _)| n).collect();
    let names: Vec<String> = ds.iter().map(|c| c.split(' ').next().unwrap().to_string()).collect();
    let wh = "rid % 3 != 0";
    let source = if d.src_query && !layout_cache(d.layout) && !layout_direct(d.layout) {
        let w = if d.src_where { format!(" WHERE {wh}") } else { String::new() };
        format!("CLICKHOUSE(QUERY {})", chdriver::lit(&format!("SELECT {} FROM {db}.src{w}", names.join(", "))))
    } else if d.src_where {
        format!("CLICKHOUSE(TABLE 'src' DB '{db}' WHERE {})", chdriver::lit(wh))
    } else {
        format!("CLICKHOUSE(TABLE 'src' DB '{db}')")
    };
    // `direct` layouts reject LIFETIME ("parameter is redundant")
    let lifetime = if layout_direct(d.layout) {
        ""
    } else if layout_cache(d.layout) && d.cache_lifetime {
        "LIFETIME(MIN 1000 MAX 2000)"
    } else {
        "LIFETIME(0)"
    };
    let range = if d.range() { " RANGE(MIN lo MAX hi)" } else { "" };
    vec![
        format!("CREATE TABLE {db}.src (rid UInt32, {}) ENGINE = {eng}", sc.join(", ")),
        format!("CREATE TABLE {db}.q ({}) ENGINE = MergeTree ORDER BY qid", q_cols.join(", ")),
        format!(
            "CREATE DICTIONARY {db}.d ({}) PRIMARY KEY {} SOURCE({source}) LAYOUT({}) {lifetime}{range}",
            ds.join(", "),
            pk.join(", "),
            layout_sql(d)
        ),
    ]
}

pub fn dict_ddl_preview(d: &DictCase) -> Vec<String> {
    let mut v = ddl(d);
    if !d.rows.is_empty() {
        let rows: Vec<String> = d.rows.iter().map(|r| row_sql(d, r)).collect();
        v.push(format!("INSERT INTO src VALUES {}", rows.join(", ")));
    }
    v.push(format!("INSERT INTO q VALUES {}", q_rows(d, &d.rows)));
    v
}

fn key_expr(d: &DictCase) -> String {
    if d.ip() {
        return "q.ip".into();
    }
    let mut k = if d.simple() {
        if d.has_null_keys() { "q.kn".to_string() } else { "q.k".to_string() }
    } else if d.ktypes.len() == 1 && d.lparam & 2 != 0 {
        "q.k0".to_string()
    } else {
        let c: Vec<String> = (0..d.ktypes.len()).map(|i| format!("q.k{i}")).collect();
        format!("tuple({})", c.join(", "))
    };
    if d.range() {
        k.push_str(", q.pt");
    }
    k
}

/// a value of attribute type `t` for row `number` of the bulk rows
fn bulk_expr(t: u8) -> &'static str {
    match t {
        0 => "toInt32(number % 1000) - 500",
        1 => "toUInt8(number % 256)",
        2 => "toString(number)",
        3 => "number / 4",
        4 => "if(number % 5 = 0, NULL, toInt32(number))",
        5 => "if(number % 3 = 0, NULL, toString(number % 100))",
        6 => "toDate(18000 + number % 1000)",
        7 => "toDecimal32(number % 1000, 2) / 4",
        8 => "arrayMap(x -> toInt32(x), range(number % 4))",
        9 => "number * 1000000007",
        10 => "if(number % 4 = 0, NULL, number / 8)",
        _ => "toDateTime(1600000000 + number)",
    }
}

fn load_rows(cx: &mut Ctx, d: &DictCase, rows: &[DRow]) -> Result<(), Stop> {
    let db = db();
    if !rows.is_empty() {
        let v: Vec<String> = rows.iter().map(|r| row_sql(d, r)).collect();
        cx.setup(&format!("INSERT INTO {db}.src SETTINGS async_insert = 0 VALUES {}", v.join(", ")), "insert_src")?;
    }
    cx.setup(&format!("INSERT INTO {db}.q SETTINGS async_insert = 0 VALUES {}", q_rows(d, rows)), "insert_q")?;
    if d.bulk && d.simple() && !d.range() && !d.hier {
        // keys 1000..21000 (unique, above the generated ones), and 64 lookups spread over 1000..26000
        let attrs: Vec<String> = d.attrs.iter().map(|a| bulk_expr(a.ty).to_string()).collect();
        cx.setup(
            &format!("INSERT INTO {db}.src SETTINGS async_insert = 0 SELECT 100000 + number, 1000 + number, {} FROM numbers(20000)", attrs.join(", ")),
            "insert_bulk",
        )?;
        let dv: Vec<String> = d.attrs.iter().map(|a| alit(a.ty, 1)).collect();
        cx.setup(
            &format!(
                "INSERT INTO {db}.q SETTINGS async_insert = 0 SELECT 100000 + number, 1000 + (number * 397) % 25000 AS kk, kk, {} FROM numbers(64)",
                dv.join(", ")
            ),
            "insert_bulk_q",
        )?;
    }
    Ok(())
}

/// lookups through the dictionary functions vs the LEFT JOIN oracle
fn check_lookups(cx: &mut Ctx, d: &DictCase, phase: &str) -> Result<(), Stop> {
    let db = db();
    let lname = LAYOUTS[d.layout as usize];
    let dn = format!("'{db}.d'");
    let key = key_expr(d);
    let nulls = d.simple() && d.has_null_keys();
    let wrap = |e: String| if nulls { format!("if(q.kn IS NULL, NULL, {e})") } else { e };
    let m = "ifNull(s.__m, 0) = 1";
    let on = if d.range() || d.ip() {
        "s.rid = q.erid".to_string()
    } else if d.simple() {
        if nulls { "s.k = q.kn".into() } else { "s.k = q.k".into() }
    } else {
        let c: Vec<String> = (0..d.ktypes.len()).map(|i| format!("s.k{i} = q.k{i}")).collect();
        c.join(" AND ")
    };
    let mbs = d.max_block_size.map(|b| format!(" SETTINGS max_block_size = {b}")).unwrap_or_default();
    let sw = if d.src_where { "rid % 3 != 0" } else { "1" };
    let dflt_of = |a: &Attr| {
        let t = ATYPES[a.ty as usize];
        match a.default {
            Some(x) => format!("CAST({} AS {t})", alit(a.ty, x)),
            None => format!("defaultValueOfTypeName('{t}')"),
        }
    };
    cx.prop = if phase.is_empty() { "dict_lookup" } else { "dict_reload" };
    // one query per attribute, then dictHas and the tuple form
    let mut groups: Vec<(String, Vec<String>, Vec<String>)> = Vec::new();
    for (i, a) in d.attrs.iter().enumerate() {
        let t = ATYPES[a.ty as usize];
        if t.starts_with("Array") && nulls {
            // a NULL key makes the result Nullable, and an Array cannot be inside Nullable (ILLEGAL_TYPE_OF_ARGUMENT)
            Stats::inc(&mut cx.st.skipped, "nullkey_array");
            continue;
        }
        let (mut got, mut exp) = (Vec::new(), Vec::new());
        got.push(format!("dictGet({dn}, 'a{i}', {key})"));
        exp.push(wrap(format!("if({m}, s.a{i}, {})", dflt_of(a))));
        // dictGetOrDefault with a per-row default in a check of its own: cache layouts take the default of another
        // row for keys cached as missing (https://github.com/ClickHouse/ClickHouse/issues/135925)
        groups.push((
            format!("{lname}_ordefault"),
            vec![format!("dictGetOrDefault({dn}, 'a{i}', {key}, q.dv{i})")],
            vec![wrap(format!("if({m}, s.a{i}, q.dv{i})"))],
        ));
        if t.starts_with("Array") {
            // an Array cannot be inside Nullable: `dictGetOrNull` rejects it (ILLEGAL_TYPE_OF_ARGUMENT)
            Stats::inc(&mut cx.st.skipped, "getornull_array");
        } else {
            got.push(format!("dictGetOrNull({dn}, 'a{i}', {key})"));
            exp.push(wrap(format!("if({m}, s.a{i}, NULL)")));
        }
        // `DEFAULT ''` and `DEFAULT 'null'` of a Nullable(String) attribute become NULL (the DDL default goes through
        // the text `null_value` of the XML config: an empty one means the type default, and `null` parses as NULL)
        let textual_null = t == "Nullable(String)" && a.default.is_some_and(|x| matches!(alit(a.ty, x).as_str(), "''" | "'null'"));
        let name = if textual_null { "nullable_string_textual_default".to_string() } else { lname.to_string() };
        groups.push((name, got, exp));
    }
    {
        let mut got = vec![format!("dictHas({dn}, {key})")];
        let mut exp = vec![wrap(format!("toUInt8({m})"))];
        if d.attrs.len() >= 2 && !nulls {
            let names: Vec<String> = (0..d.attrs.len()).map(|i| format!("'a{i}'")).collect();
            got.push(format!("dictGet({dn}, ({}), {key})", names.join(", ")));
            let parts: Vec<String> = d.attrs.iter().enumerate().map(|(i, a)| format!("if({m}, s.a{i}, {})", dflt_of(a))).collect();
            exp.push(format!("tuple({})", parts.join(", ")));
        }
        let textual = d.attrs.iter().any(|a| {
            ATYPES[a.ty as usize] == "Nullable(String)" && a.default.is_some_and(|x| matches!(alit(a.ty, x).as_str(), "''" | "'null'"))
        });
        groups.push((if textual && got.len() > 1 { "nullable_string_textual_default".into() } else { format!("{lname}_has") }, got, exp));
    }
    // constant keys (the const-column path of the dictionary functions) for a few lookups
    if !d.range() && !d.ip() {
        let consts: Vec<(usize, &Vec<i64>)> = d.lookups.iter().enumerate().filter_map(|(i, l)| l.key.as_ref().map(|k| (i, k))).take(3).collect();
        let attrs: Vec<usize> = (0..d.attrs.len())
            .filter(|&i| {
                let a = &d.attrs[i];
                let t = ATYPES[a.ty as usize];
                !(t == "Nullable(String)" && a.default.is_some_and(|x| matches!(alit(a.ty, x).as_str(), "''" | "'null'")))
            })
            .collect();
        if !consts.is_empty() {
            let mut exp = Vec::new();
            for &i in &attrs {
                exp.push(format!("if({m}, s.a{i}, {})", dflt_of(&d.attrs[i])));
            }
            exp.push(format!("toUInt8({m})"));
            let ids: Vec<String> = consts.iter().map(|(q, _)| q.to_string()).collect();
            let exp_sql = format!(
                "SELECT q.qid, {} FROM {db}.q AS q LEFT JOIN (SELECT *, 1 AS __m FROM {db}.src WHERE {sw}) AS s ON {on} WHERE q.qid IN ({}) ORDER BY q.qid SETTINGS join_use_nulls = 1",
                exp.join(", "),
                ids.join(", ")
            );
            // one query per key: a UNION ALL of constant rows would fold the constants `-0.` and `0.` into one
            // (they compare equal as fields), which is not about dictionaries
            let expected = match cx.q(&exp_sql)? {
                Ok(r) => Some(r),
                Err(e) => {
                    Stats::inc(&mut cx.st.skipped, format!("oracle__const__{}", chdriver::msg_words(e.msg())));
                    None
                }
            };
            if let Some(expected) = expected {
                let exp_lines: Vec<&str> = expected.lines().collect();
                for (n, (qid, k)) in consts.iter().enumerate() {
                    let kl = if d.simple() {
                        format!("toUInt64({})", klit(0, k[0]))
                    } else {
                        let c: Vec<String> = d.ktypes.iter().enumerate().map(|(i, &t)| format!("CAST({} AS {})", klit(t, k[i]), KTYPES[t as usize])).collect();
                        format!("tuple({})", c.join(", "))
                    };
                    let mut cols = vec![format!("{qid}")];
                    for &i in &attrs {
                        cols.push(format!("dictGet({dn}, 'a{i}', {kl})"));
                    }
                    cols.push(format!("dictHas({dn}, {kl})"));
                    let got_sql = format!("SELECT {}", cols.join(", "));
                    let line = exp_lines.get(n).map(|l| format!("{l}\n")).unwrap_or_default();
                    cx.check_text(&format!("{lname}_const"), &line, &exp_sql, &got_sql)?;
                }
            }
        }
    }
    for (name, got, exp) in groups {
        let got_sql = format!("SELECT q.qid, {} FROM {db}.q AS q ORDER BY q.qid{mbs}", got.join(", "));
        let exp_sql = format!(
            "SELECT q.qid, {} FROM {db}.q AS q LEFT JOIN (SELECT *, 1 AS __m FROM {db}.src WHERE {sw}) AS s ON {on} ORDER BY q.qid SETTINGS join_use_nulls = 1",
            exp.join(", ")
        );
        cx.check(&name, &exp_sql, &got_sql)?;
    }

    if d.hier {
        cx.prop = if phase.is_empty() { "dict_hierarchy" } else { "dict_reload" };
        let hg = format!(
            "SELECT q.qid, arraySort(dictGetChildren({dn}, q.k)), arraySort(dictGetDescendants({dn}, q.k, 1)) FROM {db}.q AS q WHERE q.kn IS NOT NULL ORDER BY q.qid{mbs}"
        );
        let he = format!(
            "SELECT q.qid, arraySort(groupArray(s.k)) AS c, c FROM {db}.q AS q LEFT JOIN (SELECT * FROM {db}.src WHERE {sw}) AS s ON s.p = q.k WHERE q.kn IS NOT NULL GROUP BY q.qid ORDER BY q.qid SETTINGS join_use_nulls = 1"
        );
        match cx.check(&format!("children_{lname}{phase}"), &he, &hg) {
            Err(Stop::Fail(f)) if f.msg.contains("NOT_IMPLEMENTED") || f.msg.contains("does not support hierarchy") || f.msg.contains("is not supported") => {
                Stats::inc(&mut cx.st.skipped, format!("hierarchy_unsupported__{lname}"));
            }
            r => r?,
        }
        let hh = format!(
            "SELECT q.qid, dictGetHierarchy({dn}, q.k), arraySort(dictGetDescendants({dn}, q.k, 0)), arraySort(dictGetDescendants({dn}, q.k, 2)), \
             dictIsIn({dn}, q.k, q.anc) FROM {db}.q AS q WHERE q.kn IS NOT NULL ORDER BY q.qid{mbs}"
        );
        // dictIsIn(k, a) = a is in the chain of dictGetHierarchy(k): a metamorphic relation between the two functions
        let hx = format!("SELECT q.qid, q.ehier, q.edesc0, q.edesc2, has(q.ehier, q.anc) FROM {db}.q AS q WHERE q.kn IS NOT NULL ORDER BY q.qid");
        match cx.check(&format!("hierarchy_{lname}{phase}"), &hx, &hh) {
            Err(Stop::Fail(f)) if f.msg.contains("NOT_IMPLEMENTED") || f.msg.contains("does not support hierarchy") || f.msg.contains("is not supported") => {
                Stats::inc(&mut cx.st.skipped, format!("hierarchy_unsupported__{lname}"));
            }
            r => r?,
        }
    }

    // JOIN with the dictionary: direct join vs hash join (not for range layouts, and not for cache layouts, whose
    // table read returns only the resident cells, as documented)
    if !d.range() && !d.ip() && !layout_cache(d.layout) {
        cx.prop = if phase.is_empty() { "dict_join" } else { "dict_reload" };
        let jsrc = match d.join_src {
            0 => format!("{db}.d"),
            1 => format!("dictionary('{db}.d')"),
            _ => format!("{db}.dt"),
        };
        let on: Vec<String> = kcols(d).iter().map(|(n, _)| format!("q.{n} = j.{n}")).collect();
        let cols: Vec<String> = (0..d.attrs.len()).map(|i| format!("j.a{i}")).collect();
        let filt = if d.simple() { " WHERE kn IS NOT NULL" } else { "" };
        for (kind, jun) in [("LEFT", d.lparam & 1), ("INNER", 0), ("ANY LEFT", 0), ("SEMI LEFT", 0), ("ANTI LEFT", 0)] {
            let base = format!(
                "SELECT q.qid, {} FROM (SELECT * FROM {db}.q{filt}) AS q {kind} JOIN {jsrc} AS j ON {} ORDER BY q.qid SETTINGS join_use_nulls = {jun}",
                cols.join(", "),
                on.join(" AND ")
            );
            let name = format!("{}_{lname}{phase}", kind.to_lowercase().replace(' ', "_"));
            let exp = match cx.q(&format!("{base}, join_algorithm = 'hash'"))? {
                Ok(r) => r,
                Err(e) => {
                    Stats::inc(&mut cx.st.skipped, format!("join_hash__{}", chdriver::msg_words(e.msg())));
                    continue;
                }
            };
            let got_sql = format!("{base}, join_algorithm = 'direct'");
            match cx.check_text(&name, &exp, &format!("{base}, join_algorithm = 'hash'"), &got_sql) {
                Err(Stop::Fail(f)) if f.sig.contains("__error__") && f.msg.contains("NOT_IMPLEMENTED") => {
                    Stats::inc(&mut cx.st.skipped, format!("join_direct_unsupported__{lname}"));
                }
                r => r?,
            }
        }
    }
    Ok(())
}

pub fn run_dict(cx: &mut Ctx, d: &DictCase) -> Result<(), Stop> {
    let db = db();
    cx.setup(&format!("DROP DATABASE IF EXISTS {db} SYNC"), "setup")?;
    cx.setup(&format!("CREATE DATABASE {db}"), "setup")?;
    let stmts = ddl(d);
    cx.setup(&stmts[0], "create_src")?;
    cx.setup(&stmts[1], "create_q")?;
    load_rows(cx, d, &d.rows)?;
    let lname = LAYOUTS[d.layout as usize];
    cx.setup(&stmts[2], &format!("create_dict_{lname}"))?;
    if d.join_src == 2 && !d.range() && !d.ip() {
        let (ds, _) = dict_cols(d);
        let cols: Vec<String> = ds.iter().map(|c| c.split(" DEFAULT").next().unwrap().replace(" HIERARCHICAL", "")).collect();
        cx.setup(&format!("CREATE TABLE {db}.dt ({}) ENGINE = Dictionary({db}.d)", cols.join(", ")), "create_dict_table")?;
    }
    cx.prop = "dict_lookup";
    cx.setup(&format!("SYSTEM RELOAD DICTIONARY {db}.d"), &format!("load_{lname}"))?;
    check_lookups(cx, d, "")?;
    if let Some(p2) = &d.phase2 {
        cx.prop = "dict_reload";
        cx.must(&format!("TRUNCATE TABLE {db}.src"), "truncate")?;
        cx.must(&format!("TRUNCATE TABLE {db}.q"), "truncate")?;
        load_rows(cx, d, p2)?;
        cx.must(&format!("SYSTEM RELOAD DICTIONARY {db}.d"), &format!("reload_{lname}"))?;
        check_lookups(cx, d, "_reload")?;
    }
    Ok(())
}
