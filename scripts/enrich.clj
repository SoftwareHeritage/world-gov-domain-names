(ns enrich
  "Enrichment sources: Wikidata (subdivisions, central administration,
  academia), ROR and the sopc hosts under countries/<c>/sources/, and
  IANA, CIA Factbook and UN/DESA in
  data/sources/<source>.csv; build-qid, build-gec and build-un-ids map
  country_dir to the ids of three of them. pipeline.clj dispatches."
  (:require [common :refer :all]
            [babashka.fs :as fs]
            [clj-yaml.core :as yaml]
            [clojure.string :as str]))

;; Per-source concurrency limits. Each thread fires HTTP requests against
;; the same endpoint; numbers are picked to stay well under typical rate
;; limits while still saturating bandwidth. Tunable via env vars.
(def conc-wikidata (env-int "CONC_WIKIDATA" 3))
(def conc-iana     (env-int "CONC_IANA"     4))
(def conc-cia      (env-int "CONC_CIA"      8))
(def conc-un-desa  (env-int "CONC_UN_DESA"  4))

;; ===========================================================================
;;  Helpers: what every source does around its own fetch
;; ===========================================================================

(defn- gather
  "(f x) of each x, poured into init; nil, the next ones left alone, at
  the first f returning nil: a failed query must not pass for an empty
  answer."
  [init f xs]
  (reduce (fn [acc x] (if-let [more (f x)] (into acc more) (reduced nil))) init xs))

(defn- write-source!
  "Write countries/<c>/sources/<source>/<file>: header, then the rows
  (fetch) returns, nil when a query failed (the file is then left
  untouched: :fail). Skip an existing file unless FORCE=1."
  [country-dir source file header fetch]
  (let [out (country-src country-dir source file)]
    (if (skip? out)
      (println (str "=== " out " : SKIP (use FORCE=1 to refetch)"))
      (if-let [rows (fetch)]
        (do (write-csv-file out header rows)
            (println (str "=== " out " (" (count rows) " rows)")))
        (do (err "ERR: " country-dir ": a query failed; " out " left untouched")
            :fail)))))

(defn- update-table!
  "Set the row of a country in data/sources/<source>.csv to the {column
  value} (fetch) returns, nil when it failed (:fail). Skip an existing
  row unless FORCE=1."
  [source header country-dir fetch]
  (if (table-row-done? source country-dir)
    (println (str "=== " country-dir " " source " : SKIP"))
    (if-let [row (fetch)]
      (do (upsert-table-row! source header country-dir row)
          (println (str "=== " country-dir " -> " (source-table source)))
          (Thread/sleep 1000))
      (do (err "ERR: " country-dir ": " source " fetch failed or unreadable") :fail))))

;; ===========================================================================
;;  Mapping files -- data/<source>_<id>.csv, country_dir -> source id
;; ===========================================================================

(defn- build-country-map!
  "Write map-file (country_dir -> source id): the rows of aliases-file,
  which win, then those of (fetch-matches). Skipped once it maps 150+
  countries, unless FORCE=1. 1, with nothing written, when fetch-matches
  returns none: a failed fetch, or a page whose layout changed."
  [map-file header aliases-file label fetch-matches]
  (if (and (fs/exists? map-file)
           (not force?)
           (> (dec (count (read-csv-raw map-file))) 150))
    (do (println (str map-file " : SKIP (use FORCE=1 to rebuild)")) 0)
    (do (err "Building country_dir <-> " label " map…")
        (if-let [matches (seq (fetch-matches))]
          (let [aliases (when aliases-file (rest (read-csv-raw aliases-file)))
                dedup   (dedup-by-first (concat aliases matches))]
            (write-csv-file map-file header dedup)
            (println (str "Wrote " map-file " (" (count dedup) " countries mapped)"))
            0)
          (do (err "ERR: could not fetch the " label " list; " map-file " left untouched")
              1)))))

;; ===========================================================================
;;  subdivisions + wikidata -- first-level subdivisions, central administration
;; ===========================================================================

(def wikidata-endpoint "https://query.wikidata.org/sparql")

(defn- qid-of
  "http://www.wikidata.org/entity/Q142 -> Q142; nil on nil."
  [uri]
  (some-> uri (str/replace #"^.*/" "")))

(defn sparql
  "The bindings of a Wikidata query, as {variable value} maps; nil when
  it failed or its answer was truncated. One second apart per thread."
  [q]
  (let [bindings (-> (http-get-json wikidata-endpoint
                                    {:timeout 180
                                     :accept "application/sparql-results+json"
                                     :query-params {"query" q}})
                     :results :bindings)]
    (Thread/sleep 1000)
    (when bindings (mapv #(update-vals % :value) bindings))))

(defn- wd-values
  "wd:Q1 wd:Q2: the items of a SPARQL VALUES clause."
  [qids]
  (str/join " " (map #(str "wd:" %) qids)))

(def qid-map-file "data/country_qid.csv")

(def country-qids
  "{country_dir wikidata_qid} of qid-map-file."
  (delay (into {} (for [[c _ qid] (rest (read-csv-raw qid-map-file))] [c qid]))))

(defn cmd-build-qid
  "Write data/country_qid.csv (country_dir,iso3,wikidata_qid) from the
  P298 ISO3 codes of Wikidata."
  [_]
  (build-country-map!
   qid-map-file ["country_dir" "iso3" "wikidata_qid"] nil "Wikidata QID"
   (fn []
     (let [iso3->qid (into {} (map (juxt :iso3 (comp qid-of :country)))
                           (sparql "SELECT DISTINCT ?country ?iso3 WHERE { ?country wdt:P31 wd:Q6256 ; wdt:P298 ?iso3 . }"))]
       (for [c (country-dirs)
             :let [iso3 (first (str/split c #"_"))
                   qid  (iso3->qid iso3)]
             :when qid]
         [c iso3 qid])))))

;; qid type strictness. :strict excludes entities that ARE territorial units
;; (states, municipalities…) -- pure class pollution. Subnational
;; *organisations* are NOT filtered out anymore: the query captures their
;; P1001 jurisdiction and the pipeline derives a level (central vs
;; central-1 vs local): central-1 ones land in proposed.csv with their
;; level, local ones are dropped.
;; :light skips the class exclusions -- needed for classes whose strict
;; SPARQL times out (parliament does timeout).
(def wikidata-classes
  [["Q192350" "ministry"             :strict]
   ["Q11204"  "parliament"           :light]
   ["Q193445" "central_bank"         :light]
   ["Q35798"  "constitutional_court" :light]
   ["Q35749"  "supreme_court"        :light]
   ;; Government agencies cast wide (national research bodies like CNRS or
   ;; CNR are typed here, but so are subnational agencies); the
   ;; P1001-derived level sorts them out. :light -- the strict class
   ;; exclusions time out on a class this large. Cities, villages and
   ;; other territorial entities are typed here too, without P1001:
   ;; territorial-orgs finds them (:territories).
   ["Q327333" "government_agency"    :light :territories]])
   ;; Universities and research institutes: academia-classes below.

(defn wikidata-query [class-qid country-qid strictness]
  (str "SELECT DISTINCT ?org ?orgLabel ?website ?juris WHERE {\n"
       "  ?org wdt:P31/wdt:P279* wd:" class-qid " ;\n"
       "       wdt:P17 wd:" country-qid " ;\n"
       "       wdt:P856 ?website .\n"
       "  FILTER NOT EXISTS { ?org wdt:P576 ?d }\n"
       (when (= strictness :strict)
         (str/join (for [q ["Q56061" "Q10864048" "Q13220204" "Q1799794"]]
                     (str "  FILTER NOT EXISTS { ?org wdt:P31/wdt:P279* wd:" q " }\n"))))
       "  OPTIONAL { ?org wdt:P1001 ?juris . }\n"
       "  SERVICE wikibase:label { bd:serviceParam wikibase:language \"en\" }\n"
       "}"))

(def territorial-roots
  "Wikidata classes of the territorial entities: an org of a subclass of
  one is a place (a city, a village, a county, a school district) more
  than a body answering to one. Human settlement (Q486972),
  municipality (Q15284), political territorial entity (Q1048835),
  school district (Q398141); not administrative territorial entity
  (Q56061), whose closure takes in ministries and military academies."
  ["Q486972" "Q15284" "Q1048835" "Q398141"])

(defn wikidata-org-classes-query
  "The orgs of class-qid in country-qid with their direct P31 classes:
  the subclass closure of territorial-roots times out on a large
  class, its direct classes are few."
  [class-qid country-qid]
  (str "SELECT DISTINCT ?org ?cls WHERE {\n"
       "  ?org wdt:P31/wdt:P279* wd:" class-qid " ;\n"
       "       wdt:P17 wd:" country-qid " ;\n"
       "       wdt:P856 ?website ;\n"
       "       wdt:P31 ?cls .\n"
       "}"))

(defn territorial-classes-query
  "Which of cls-qids are subclasses of one of territorial-roots."
  [cls-qids]
  (str "SELECT DISTINCT ?cls WHERE {\n"
       "  VALUES ?cls { " (wd-values cls-qids) " }\n"
       "  VALUES ?root { " (wd-values territorial-roots) " }\n"
       "  ?cls wdt:P279* ?root .\n"
       "}"))

(defn juris-level
  "Level of an org from its P1001 jurisdiction QIDs: \"central\" when one
  is the country, \"central-1\" when one is a first-level subdivision,
  \"local\" otherwise, \"\" when there is none."
  [juris-qids country-qid level1-qids]
  (cond
    (empty? juris-qids)                ""
    (contains? juris-qids country-qid) "central"
    (some level1-qids juris-qids)      "central-1"
    :else                              "local"))

(defn- country-qid
  "The QID of a country per data/country_qid.csv; nil, with an error,
  when it has none."
  [country-dir]
  (or (@country-qids country-dir)
      (err "ERR: " country-dir " not in " qid-map-file ". Run 'bb pipeline build-qid' first")))

(defn subdivisions-process!
  "Write sources/wikidata/subdivisions_level1.csv (qid,label): the
  country's P150 values, dissolved ones excluded (write-source!)."
  [country-dir]
  (write-source!
   country-dir "wikidata" "subdivisions_level1.csv" ["qid" "label"]
   (fn []
     (when-let [bindings (some->> (country-qid country-dir)
                                  (format "SELECT DISTINCT ?sub ?subLabel WHERE {
  wd:%s wdt:P150 ?sub .
  FILTER NOT EXISTS { ?sub wdt:P576 ?d }
  SERVICE wikibase:label { bd:serviceParam wikibase:language \"en\" }
}")
                                  sparql)]
       (sort-by first (distinct (for [{:keys [sub subLabel]} bindings] [(qid-of sub) (or subLabel "")])))))))

(defn cmd-subdivisions [args] (iter-countries subdivisions-process! args conc-wikidata))

(defn territorial-orgs!
  "#{qid} of the orgs of class-qid in country-qid that are territorial
  entities (wikidata-org-classes-query, then territorial-classes-query
  100 classes at a time); nil when a query failed."
  [class-qid country-qid]
  (when-let [pairs (sparql (wikidata-org-classes-query class-qid country-qid))]
    (when-let [territorial (gather #{} #(some->> (sparql (territorial-classes-query %)) (map :cls))
                                   (partition-all 100 (sort (set (map (comp qid-of :cls) pairs)))))]
      (set (for [{:keys [org cls]} pairs :when (territorial cls)] (qid-of org))))))

(defn org-level
  "Level of an org from its P1001 jurisdictions (juris-level); an org
  without any that is a territorial entity (territorial? true) is
  central-1 when a first-level subdivision, central when the country,
  local otherwise. Pure."
  [org juris territorial? country-qid level1]
  (let [level (juris-level juris country-qid level1)]
    (cond
      (or (seq level) (not territorial?)) level
      (= org country-qid)                 "central"
      (contains? level1 org)              "central-1"
      :else                               "local")))

(defn wikidata-bindings->rows
  "[type label website hostname level] rows of the bindings of one class
  query, one per distinct host, the level derived per org from all its
  jurisdictions (org-level), territorial the #{qid} of the territorial
  entities among them. Pure."
  [type bindings {:keys [country-qid level1]} territorial]
  (distinct
   (for [[uri bs] (group-by :org bindings)
         :let [org   (qid-of uri)
               juris (set (keep (comp qid-of :juris) bs))
               level (org-level org juris (contains? territorial org) country-qid level1)]
         {:keys [orgLabel website]} bs
         :let [host (extract-host website)]
         :when host]
     [type orgLabel website host level])))

(defn- wikidata-class-rows!
  "Run one class query for a country and return its rows
  (wikidata-bindings->rows); retry a failed :strict query as :light;
  look the territorial entities up when the class says :territories.
  nil when a query failed."
  [{:keys [country-qid] :as ctx} [qid type strictness territories]]
  (let [bindings    (or (sparql (wikidata-query qid country-qid strictness))
                        (when (= strictness :strict)
                          (sparql (wikidata-query qid country-qid :light))))
        territorial (and bindings (if territories (territorial-orgs! qid country-qid) #{}))]
    (if (and bindings territorial)
      (wikidata-bindings->rows type bindings ctx territorial)
      (err "  [" country-qid " " type "] query failed"))))

(declare academia-tiers)

(defn- country-ctx
  "What levels an org of a country: :country-qid, :level1 (the QIDs of
  the first-tier subdivisions), :level1-pattern (their labels) and
  :tiers (academia-tiers, central by default). nil, with an error,
  without its QID or subdivisions file."
  [country-dir]
  (if-not (fs/exists? (subdivisions-file country-dir))
    (err "ERR: " (subdivisions-file country-dir) " missing. Run 'bb pipeline subdivisions' first")
    (when-let [qid (country-qid country-dir)]
      (let [subs (read-subdivisions country-dir)]
        {:country-qid    qid
         :level1         (set (map first subs))
         :level1-pattern (level1-pattern (map second subs))
         :tiers          (get academia-tiers (first (str/split country-dir #"_")) {:default "central"})}))))

(def wikidata-header ["type" "label" "website" "hostname" "level"])

(defn wikidata-process!
  "Write sources/wikidata/central_admin.csv (wikidata-header), one query
  per class of wikidata-classes (write-source!)."
  [country-dir]
  (write-source!
   country-dir "wikidata" "central_admin.csv" wikidata-header
   (fn []
     (when-let [ctx (country-ctx country-dir)]
       (some->> (gather [] #(wikidata-class-rows! ctx %) wikidata-classes)
                distinct
                (sort-by #(nth % 3)))))))

(defn cmd-wikidata [args] (iter-countries wikidata-process! args conc-wikidata))

;; ===========================================================================
;;  academia -- public universities and research institutes
;; ===========================================================================
;; The universities and research institutes of the central government
;; or of the first tier below it. Wikidata seldom says who runs them
;; (P137 operator, P749 parent, P127 owner, P1001 jurisdiction: 9 of the
;; 264 public universities of Germany, none in France), so academia-level
;; falls back on the class, the label and how the country organises its
;; universities (academia-tiers). An org it places at no level keeps a
;; blank level, for the curation to see it in proposed.csv; one its
;; authorities place below the first tier is left out.

(def academia-classes
  "[class-qid type kind extra]: extra, SPARQL patterns narrowing a broad
  class."
  [["Q875538"   "public_university"   :university]
   ["Q62078547" "public_university"   :university]
   ;; public educational institution of the United States: the public
   ;; universities Wikidata types nowhere else, but also 180 schools
   ;; (K-12) and 600 community colleges, mostly run by local districts
   ["Q23002039" "public_university"   :university
    (str "  ?org wdt:P31/wdt:P279* wd:Q38723 .\n"
         "  FILTER NOT EXISTS { ?org wdt:P31 wd:Q1336920 }\n")]
   ["Q1145118"  "national_university" :university]
   ["Q265662"   "national_university" :university]
   ["Q31855"    "research_institute"  :research]])

(def national-university-classes
  (for [[qid type] academia-classes :when (= type "national_university")] qid))

(def academia-excluded-classes
  ;; private and religious typings under the public subtrees
  ["Q902104"    ; private university
   "Q23002042"  ; private educational institution
   "Q23002054"  ; private not-for-profit educational institution
   "Q557206"    ; Catholic university
   "Q2120466"   ; pontifical university
   "Q14911880"  ; seminary
   "Q1322589"]) ; Roman College

(def academia-excluded-types
  ;; direct P31 only: the subclass closure of these times out
  ["Q4830453"   ; business
   "Q783794"    ; company
   "Q2467461"]) ; academic department (a research institute subclass)

(defn academia-query [class-qid country-qid & [extra]]
  (str "SELECT DISTINCT ?org ?orgLabel ?website ?juris ?auth ?authJuris WHERE {\n"
       "  ?org wdt:P31/wdt:P279* wd:" class-qid " ;\n"
       "       wdt:P17 wd:" country-qid " ;\n"
       "       wdt:P856 ?website .\n"
       extra
       "  FILTER NOT EXISTS { ?org wdt:P576 ?d }\n"
       (str/join (for [q academia-excluded-classes]
                   (str "  FILTER NOT EXISTS { ?org wdt:P31/wdt:P279* wd:" q " }\n")))
       (str/join (for [q academia-excluded-types]
                   (str "  FILTER NOT EXISTS { ?org wdt:P31 wd:" q " }\n")))
       ;; the territory an org answers to (P1001) and the organisations
       ;; running it (operator, parent, owner) with their own territory
       "  OPTIONAL { ?org wdt:P1001 ?juris . }\n"
       "  OPTIONAL { ?org wdt:P137|wdt:P749|wdt:P127 ?auth .\n"
       "             OPTIONAL { ?auth wdt:P1001 ?authJuris . } }\n"
       "  SERVICE wikibase:label { bd:serviceParam wikibase:language \"en\" }\n"
       "}"))

(def academia-tiers
  "How a country runs its public universities, by ISO3, when not the
  unitary {:default \"central\"}: :default, the level of a university
  nothing else places (nil: left out); :subdiv? and :state?, central-1
  for a label naming a subdivision or the word state; :national?
  false, the word national says nothing (National University is
  private)."
  {"USA" {:default "central-1" :subdiv? true :state? true :national? false}
   "DEU" {:default "central-1" :subdiv? true}
   "CAN" {:default "central-1" :subdiv? true}
   "BEL" {:default "central-1" :subdiv? true}
   "ESP" {:default "central-1" :subdiv? true}
   "CHE" {:default "central-1" :subdiv? true}
   "BIH" {:default "central-1" :subdiv? true}
   ;; 116 universities answer to central ministries (教育部, 工信部,
   ;; 国家民委, 中科院…), the 1,000+ others to a province
   "CHN" {:default "central-1" :subdiv? true}
   "GBR" {:default "central"   :subdiv? true}
   ;; ~90 national universities (国立), ~100 public ones run by a
   ;; prefecture or a city (公立), 600+ private ones
   "JPN" {:default nil :subdiv? true}
   "AUS" {:default nil :subdiv? true :state? true}
   "IND" {:default nil :subdiv? true :state? true}
   "BRA" {:default nil :subdiv? true :state? true}
   "MEX" {:default nil :subdiv? true :state? true}
   "NGA" {:default nil :subdiv? true :state? true}
   "PAK" {:default nil :subdiv? true}
   "ARE" {:default nil :subdiv? true}})

(def central-label-pattern
  #"(?iu)\b(?:federal|fédérale?|bundes\p{L}*|central university)\b")

(def national-label-pattern
  #"(?iu)\b(?:nationale?|nacional|nazionale)\b")

(def subnational-label-pattern
  #"(?iu)\b(?:estadual|estatal|provincial|provinciale|regional|régionale?|cantonal|kantonale?|landes\p{L}*)\b")

(def federal-district-pattern
  ;; a federal district is a first-level subdivision, not the federation
  #"(?iu)\b(?:distrito federal|federal district|district fédéral)\b")

(defn academia-level
  "Level of a university or research institute, \"local\" below the first
  tier, nil when no signal places it. In order: its territories
  (:juris, the P1001 of the org and of its authorities), its
  authorities (:auths) when the country or a subdivision, the national
  university class, a central or national label, then for a university
  only the subnational labels and the country's default
  (academia-tiers). Pure."
  [{:keys [kind type label juris auths country-qid level1 level1-pattern tiers]}]
  (let [juris-lvl  (juris-level (set juris) country-qid level1)
        auth-level (if (= juris-lvl "")
                     (juris-level (set (filter #(or (= % country-qid) (contains? level1 %)) auths))
                                  country-qid level1)
                     juris-lvl)
        raw        (or label "")
        label      (str/replace raw federal-district-pattern "")
        university? (= kind :university)
        {:keys [default subdiv? state? national?] :or {national? true}} tiers]
    (cond
      ;; run by a city or a county: local, whatever the label says
      (#{"central" "central-1" "local"} auth-level) auth-level
      (= type "national_university")                "central"
      (re-find central-label-pattern label)         "central"
      (and national?
           (re-find national-label-pattern label))  "central"
      ;; the place a research institute's label names is where it
      ;; stands, not who runs it: the subnational signals below only
      ;; place universities
      (not university?)                             nil
      (not= raw label)                              "central-1"
      (re-find subnational-label-pattern label)     "central-1"
      (and state? (re-find #"(?iu)\bstate\b" label)) "central-1"
      (and subdiv? level1-pattern
           (re-find level1-pattern label))          "central-1"
      :else                                         default)))

(def level-rank
  "Sort key of a level in the academia and ror files: central first, a
  blank (unknown) level last, so that the dedup per host and label
  keeps the most precise row."
  {"central" 0 "central-1" 1})

(defn- best-per-host-label
  "One row per [hostname label] pair, the one of the best level, sorted
  by host, level-rank and label: label at index 1, hostname at index 3,
  level last (academia and ror rows alike)."
  [rows]
  (let [order (juxt #(nth % 3) #(get level-rank (peek %) 2) second)]
    (->> (sort-by order rows)
         (map (juxt (juxt #(nth % 3) second) identity))
         index-first
         vals
         (sort-by order))))

(defn- org-facts
  "{:juris :auths} of the bindings of one org: the QIDs of its
  territories, its authorities' included, and of its authorities."
  [bs]
  (let [values (fn [& ks] (set (for [b bs, k ks :when (k b)] (qid-of (k b)))))]
    {:juris (values :juris :authJuris) :auths (values :auth)}))

(defn academia-bindings->rows
  "Rows (wikidata-header) of the bindings of one academia class query,
  one per distinct host; level blank for an org academia-level places
  nowhere, the local ones dropped. ctx: country-ctx. Pure."
  [ctx [_ type kind] bindings]
  (distinct
   (for [[_ bs] (group-by :org bindings)
         :let [label (:orgLabel (first bs) "")
               level (academia-level (merge ctx (org-facts bs) {:kind kind :type type :label label}))]
         :when (not= level "local")
         {:keys [website]} bs
         :let [host (extract-host website)]
         :when host]
     [type label website host (or level "")])))

(defn academia-process!
  "Write sources/wikidata/academia.csv (wikidata-header): the country's
  universities and research institutes, level central, central-1 or
  blank (unknown), the local ones left out, one query per class of
  academia-classes (write-source!). One row per org and host: an org
  typed under two classes would count twice in propose."
  [country-dir]
  (write-source!
   country-dir "wikidata" "academia.csv" wikidata-header
   (fn []
     (when-let [ctx (country-ctx country-dir)]
       (some->> academia-classes
                (gather [] (fn [[qid type _ extra :as cls]]
                             (if-let [bindings (sparql (academia-query qid (:country-qid ctx) extra))]
                               (academia-bindings->rows ctx cls bindings)
                               (err "  [" country-dir " " type " " qid "] query failed"))))
                best-per-host-label
                (sort-by (juxt #(nth % 3) second)))))))

(defn cmd-academia [args] (iter-countries academia-process! args conc-wikidata))

;; ===========================================================================
;;  ror -- universities per the Research Organization Registry
;; ===========================================================================
;; ror.org (CC0) lists the world's research organisations with a
;; website, types and a country. Its education type takes in schools,
;; school boards and académies, and ROR never says who runs an
;; organisation nor whether it is public: the rows are candidates for
;; propose (source ror, +2), never a registry. Kept: the organisations
;; a name of which calls a university or an institute of higher
;; education (ror-university-pattern; colleges and academies are too
;; broad). Wikidata, through the QID ROR gives most of them, tells the
;; private ones, left out (private classes; 私立, 民办 or 사립 in the
;; description: classes alone miss most private universities of Japan),
;; the national ones (class, or 国立/國立/국립 in the description) and
;; the authorities and territories; academia-level then levels them, a
;; local one left out, a blank level when no signal places it.

(def conc-ror (env-int "CONC_ROR" 2))

(def ror-api-url "https://api.ror.org/v2/organizations")

(def ror-university-pattern
  #"(?iu)universit|univerz|uniwersytet|universidad|yliopisto|háskól|egyetem|πανεπιστήμ|университет|університет|üniversite|大学|대학|جامعة|دانشگاه|विश्वविद्यालय|polytech|politecn|politécn|politeknik|hochschule|institute of technology|instituto tecnol|école (?:nationale|normale|centrale|polytechnique|des mines|des ponts|supérieure)")

(def ror-id-alphabet
  "The characters a ROR id draws on after its leading 0 (Crockford's
  base32: no i, l, o, u)."
  "0123456789abcdefghjkmnpqrstvwxyz")

(defn ror-slice
  "The active education organisations of a country whose ROR id starts
  with prefix, parsed: {:items [...] :number_of_results n}, items capped
  at one page of 20; nil on failure or on an unreadable answer."
  [iso2 prefix]
  (http-get-json ror-api-url
                 {:timeout 60
                  :query-params {"filter" (str "types:education,status:active,"
                                               "locations.geonames_details.country_code:" iso2)
                                 ;; the slash needs escaping in the Lucene syntax
                                 "query.advanced" (str "id:*ror.org\\/" prefix "*")}}))

(defn ror-fetch-all
  "Every active education organisation of a country, nil when a request
  fails or a slice comes back short. The API pages in no stable order
  (a quarter of Iraq's orgs lost in 10/2026): the ids are split by
  prefix until each slice fits in one page."
  ([iso2] (ror-fetch-all iso2 "0"))
  ([iso2 prefix]
   (when-let [{:keys [items number_of_results]} (ror-slice iso2 prefix)]
     (Thread/sleep 250)
     (let [n (or number_of_results 0)]
       (if (<= n 20)
         (vec items)
         (let [orgs (gather [] #(ror-fetch-all iso2 (str prefix %)) ror-id-alphabet)]
           (if (= n (count orgs))
             orgs
             (do (err "ERR: ROR " iso2 ": " n " orgs under id prefix " prefix
                      ", " (count orgs) " fetched")
                 nil))))))))

(defn- ror-org-wikidata
  "The Wikidata QID of a ROR organisation, nil when it has none."
  [{:keys [external_ids]}]
  (some #(when (= "wikidata" (:type %)) (first (:all %))) external_ids))

(def private-description-pattern #"私立|民办|民辦|사립")
(def national-description-pattern #"国立|國立|국립")

(defn ror-wikidata-query
  "What Wikidata says of the qids: private (a private class or a
  business), national (a national university class), the descriptions
  in Chinese, Japanese and Korean, the territories and authorities."
  [qids]
  (str "SELECT ?org ?private ?national ?desc ?juris ?auth ?authJuris WHERE {\n"
       "  VALUES ?org { " (wd-values qids) " }\n"
       "  BIND((EXISTS { ?org wdt:P31/wdt:P279* ?p . VALUES ?p { " (wd-values academia-excluded-classes) " } }\n"
       "        || EXISTS { ?org wdt:P31 ?b . VALUES ?b { wd:Q4830453 wd:Q783794 } }) AS ?private)\n"
       "  BIND(EXISTS { ?org wdt:P31/wdt:P279* ?n . VALUES ?n { " (wd-values national-university-classes) " } } AS ?national)\n"
       "  OPTIONAL { ?org schema:description ?desc . FILTER(lang(?desc) IN (\"ja\", \"zh\", \"zh-hant\", \"ko\")) }\n"
       "  OPTIONAL { ?org wdt:P1001 ?juris . }\n"
       "  OPTIONAL { ?org wdt:P137|wdt:P749|wdt:P127 ?auth .\n"
       "             OPTIONAL { ?auth wdt:P1001 ?authJuris . } }\n"
       "}"))

(defn ror-wikidata-facts
  "{qid {:private? :national? :juris :auths}} of qids, 100 per query;
  nil when a query failed."
  [qids]
  (gather {}
          (fn [batch]
            (when-let [bindings (sparql (ror-wikidata-query batch))]
              (for [[org bs] (group-by :org bindings)
                    :let [flag? (fn [k re] (boolean (some #(or (= "true" (k %)) (re-find re (:desc % ""))) bs)))]]
                [(qid-of org) (assoc (org-facts bs)
                                     :private?  (flag? :private private-description-pattern)
                                     :national? (flag? :national national-description-pattern))])))
          (partition-all 100 (distinct qids))))

(defn ror-org->row
  "[ror label website hostname wikidata level] of a ROR organisation;
  nil without a university name or a website, or when the Wikidata
  facts of its QID say private or local. Level blank when
  academia-level places it nowhere. ctx: country-ctx. Pure."
  [ctx facts {:keys [id names links] :as org}]
  (let [all-names (keep :value names)
        label (or (some #(when (some #{"ror_display"} (:types %)) (:value %)) names)
                  (first all-names) "")
        url   (some #(when (= "website" (:type %)) (:value %)) links)
        host  (extract-host url)
        wd    (ror-org-wikidata org)
        {:keys [private? national? juris auths]} (get facts wd)
        university? (some #(re-find ror-university-pattern %) all-names)
        level (when university?
                (academia-level (assoc ctx :kind :university
                                       :type (if national? "national_university" "education")
                                       :label label :juris juris :auths auths)))]
    (when (and host university? (valid-hostname? host)
               (not private?) (not= level "local"))
      [(str/replace id #"^https://ror\.org/" "") label url host (or wd "") (or level "")])))

(defn ror-process!
  "Write sources/ror/universities.csv: the country's public
  universities per ROR (ror-org->row), one row per org and host, the
  most precise level winning (write-source!)."
  [country-dir]
  (write-source!
   country-dir "ror" "universities.csv" ["ror" "label" "website" "hostname" "wikidata" "level"]
   (fn []
     (when-let [ctx (country-ctx country-dir)]
       (when-let [orgs (ror-fetch-all (government-field country-dir "iso2"))]
         (when-let [facts (ror-wikidata-facts (keep ror-org-wikidata orgs))]
           (best-per-host-label (keep #(ror-org->row ctx facts %) orgs))))))))

(defn cmd-ror [args] (iter-countries ror-process! args conc-ror))

;; ===========================================================================
;;  iana -- ccTLD and its manager
;; ===========================================================================

(defn iana-process!
  "Set the ccTLD of a country, the one of its portal, and its manager
  in data/sources/iana.csv (update-table!)."
  [country-dir]
  (if-let [portal (government-field country-dir "Government Portal Domain")]
    (let [cctld (str/lower-case (last (str/split portal #"\.")))]
      (update-table!
       "iana" ["country_dir" "cctld" "manager"] country-dir
       (fn []
         (when-let [html (http-get (str "https://www.iana.org/domains/root/db/" cctld ".html"))]
           {"cctld"   (str "." cctld)
            "manager" (str/trim (or (second (re-find #"<h2>ccTLD Manager</h2>[\s\S]*?<b>([^<]+)" html))
                                    (second (re-find #"<h2>Sponsoring Organisation</h2>[\s\S]*?<b>([^<]+)" html))
                                    ""))}))))
    (err "  [" country-dir "] no portal in data/world-governments.csv")))

(defn cmd-iana [args] (iter-countries iana-process! args conc-iana))

;; ===========================================================================
;;  cia -- Government section of the CIA World Factbook
;; ===========================================================================

(def factbook-map-file "data/factbook_gec.csv")

(defn cmd-build-gec
  "Write data/factbook_gec.csv (country_dir,gec,region) from the file
  tree and SUMMARY.md of factbook.json, corrected by
  data/factbook_aliases.csv."
  [_]
  (build-country-map!
   factbook-map-file ["country_dir" "gec" "region"] "data/factbook_aliases.csv" "Factbook GEC"
   (fn []
     (let [tree    (http-get-json "https://api.github.com/repos/factbook/factbook.json/git/trees/master?recursive=1")
           summary (http-get "https://raw.githubusercontent.com/factbook/factbook.json/master/SUMMARY.md")
           regions (into {} (for [{:keys [path]} (:tree tree)
                                  :let [[_ region gec] (re-matches #"([^/]+)/([^/]+)\.json" path)]
                                  :when gec]
                              [gec region]))]
       (for [[_ gec name] (re-seq #"`([a-z]+)` ([^`\n]+)" (or summary ""))
             :let [dir (@slug->country-dir (normalize-name name))]
             :when (and dir (regions gec))]
         [dir gec (regions gec)])))))

(def html-entities
  ;; &amp; comes LAST: decoding it first would turn a double-encoded
  ;; &amp;lt; into &lt; then <, and the tag-strip would swallow the text
  [["&lt;" "<"] ["&gt;" ">"] ["&quot;" "\""] ["&eacute;" "é"] ["&egrave;" "è"]
   ["&ecirc;" "ê"] ["&agrave;" "à"] ["&acirc;" "â"] ["&ccedil;" "ç"]
   ["&ouml;" "ö"] ["&auml;" "ä"] ["&uuml;" "ü"] ["&ntilde;" "ñ"] ["&amp;" "&"]])

(defn decode-html
  "The text of an HTML fragment: entities decoded, tags dropped, blanks
  collapsed. Astral codepoints need Character/toChars: (char n) throws
  beyond 0xFFFF."
  [s]
  (let [codepoint (fn [radix] (fn [[_ n]] (String. (Character/toChars (Integer/parseInt n radix)))))
        s (-> s
              (str/replace #"&#x([0-9a-fA-F]+);" (codepoint 16))
              (str/replace #"&#(\d+);" (codepoint 10)))]
    (single-line (str/replace (reduce (fn [s [entity c]] (str/replace s entity c)) s html-entities)
                              #"<[^>]+>" ""))))

(def cia-fields
  "[column path-in-the-Government-section] of the Factbook fields kept."
  [["government_type"         ["Government type"]]
   ["capital"                 ["Capital" "name"]]
   ["chief_of_state"          ["Executive branch" "chief of state"]]
   ["head_of_government"      ["Executive branch" "head of government"]]
   ["judicial_highest_courts" ["Judicial branch" "highest court(s)"]]])

(defn cia-process!
  "Set the cia-fields of a country in data/sources/cia_factbook.csv
  (update-table!), gec-of the rows of factbook-map-file."
  [gec-of country-dir]
  (if-let [[_ gec region] (gec-of country-dir)]
    (update-table!
     "cia_factbook" (into ["country_dir"] (map first cia-fields)) country-dir
     (fn []
       (when-let [gov (:Government (http-get-json (str "https://raw.githubusercontent.com/factbook/factbook.json/master/"
                                                       region "/" gec ".json")))]
         (into {} (for [[col path] cia-fields]
                    [col (some-> (get-in gov (conj (mapv keyword path) :text)) decode-html)])))))
    (err "  [" country-dir "] no Factbook GEC mapping")))

(defn cmd-cia [args]
  (if (fs/exists? factbook-map-file)
    (iter-countries (partial cia-process! (mapping-rows factbook-map-file)) args conc-cia)
    (do (err "ERR: " factbook-map-file " missing. Run 'bb pipeline build-gec' first") 1)))

;; ===========================================================================
;;  un-desa -- national portal and EGDI rank
;; ===========================================================================

(def un-desa-map-file "data/un_desa_ids.csv")

(defn cmd-build-un-ids
  "Write data/un_desa_ids.csv (country_dir,un_id,un_name) from the
  UN/DESA Data-Center page, corrected by data/un_desa_aliases.csv."
  [_]
  (build-country-map!
   un-desa-map-file ["country_dir" "un_id" "un_name"] "data/un_desa_aliases.csv" "UN/DESA id"
   (fn []
     (for [[_ id name] (distinct (re-seq #"/Data/Country-Information/id/(\d+)-([A-Za-z-]+)"
                                         (or (http-get-curl "https://publicadministration.un.org/egovkb/en-us/Data-Center") "")))
           :let [dir (@slug->country-dir (normalize-name name))]
           :when dir]
       [dir id name]))))

(defn un-desa-process!
  "Set the national portal and EGDI rank of a country in
  data/sources/un_desa.csv (update-table!), un-id-of the rows of
  un-desa-map-file."
  [un-id-of country-dir]
  (if-let [[_ un-id un-name] (un-id-of country-dir)]
    (update-table!
     "un_desa" ["country_dir" "national_portal" "egdi_rank"] country-dir
     (fn []
       (let [html   (or (http-get-curl (str "https://publicadministration.un.org/egovkb/en-us/Data/Country-Information/id/"
                                            un-id "-" un-name)) "")
             portal (second (re-find #"<a href=\"([^\"]+)\">National Portal</a>" html))
             rank   (re-find #"Rank \d+ of \d+" html)]
         ;; neither: a maintenance page served with a 200
         (when (or portal rank)
           {"national_portal" (str/trim (or portal "")) "egdi_rank" (or rank "")}))))
    (err "  [" country-dir "] no UN/DESA id mapping")))

(defn cmd-un-desa [args]
  (if (fs/exists? un-desa-map-file)
    (iter-countries (partial un-desa-process! (mapping-rows un-desa-map-file)) args conc-un-desa)
    (do (err "ERR: " un-desa-map-file " missing. Run 'bb pipeline build-un-ids' first") 1)))

;; ===========================================================================
;;  sopc -- hosts of the public-sector code sources of swh-sopc-data-sources
;; ===========================================================================

(def sopc-files ["data/sources_code.yaml" "data/sources_code_maybe.yaml"])

(def sopc-shared-hosts
  "Code platforms shared by everyone: their hosts name no public body."
  #{"github.com" "github.io" "githubusercontent.com" "gitlab.com" "gitlab.io"
    "bitbucket.org" "codeberg.org" "framagit.org" "gitee.com" "sourceforge.net"})

(defn sopc-source-hosts
  "[host evidence] of one source of a sources_code YAML: the hosts of its
  url, api and website (the organization's own, for a GitHub org), off
  the shared platforms. nil for a community-run source or an
  unverified affiliation. Pure."
  [section {:strs [name region url api website maintainer notes]}]
  (when-not (or maintainer (re-find #"(?i)unverified" (str notes)))
    (let [evidence (str name (when region (str " (" region ")"))
                        (if (= section "github_orgs") " -- GitHub org" " -- code catalog"))]
      (for [u (concat [url website] (if (sequential? api) api [api]))
            :let [h (extract-host (str u))]
            :when (and h (valid-hostname? h)
                       (not (host-covered? h sopc-shared-hosts)))]
        [h evidence]))))

(def sopc-hosts-by-iso2
  "{ISO2 [[host evidence] …]} of every source of sopc-files; nil when
  the checkout is missing."
  (delay
    (let [paths (map #(str (fs/path sopc-dir %)) sopc-files)]
      (when (every? fs/exists? paths)
        (apply merge-with into
               (for [path paths
                     [iso2 sections] (yaml/parse-string (slurp path) :keywords false)
                     [section sources] sections]
                 {(str iso2) (vec (mapcat #(sopc-source-hosts section %) sources))}))))))

(defn sopc-process!
  "Write countries/<c>/sources/sopc/hosts.csv (hostname,evidence): the
  hosts of the country's code sources, deleted when it has none."
  [country-dir]
  (let [out  (country-src country-dir "sopc" "hosts.csv")
        rows (->> (get @sopc-hosts-by-iso2 (government-field country-dir "iso2"))
                  index-first
                  (sort-by key))]
    (if (empty? rows)
      (fs/delete-if-exists out)
      (do (write-csv-file out ["hostname" "evidence"] rows)
          (println (str "=== " country-dir " -> " out " (" (count rows) " hosts)"))))))

(defn cmd-sopc
  "sopc-process! over the countries of args (all by default). 0 with a
  warning, every file left as is, without a swh-sopc-data-sources
  checkout at SOPC_DIR."
  [args]
  (if @sopc-hosts-by-iso2
    (iter-countries sopc-process! args)
    (do (err "WARN: no " (str/join ", " sopc-files) " under " sopc-dir
             " (set SOPC_DIR); sources/sopc/ left as is")
        0)))

;; ===========================================================================
;;  enrich = build-qid + build-gec + build-un-ids + subdivisions, then
;;  the six sources in parallel
;; ===========================================================================

(defn cmd-enrich
  "Run build-qid, build-gec, build-un-ids and subdivisions, then the
  six sources in parallel, the end of their logs shown once all finish.
  1 when a step failed, 0 otherwise."
  [args]
  (err "-> build-qid + build-gec + build-un-ids + subdivisions…")
  (let [built   (mapv #(% args) [cmd-build-qid cmd-build-gec cmd-build-un-ids cmd-subdivisions])
        _       (err "-> wikidata + ror + sopc + iana + cia + un-desa (all in parallel)…")
        ;; academia after wikidata, not beside it: both query the same
        ;; SPARQL endpoint, conc-wikidata at a time
        sources [["wikidata" #(max (cmd-wikidata args) (cmd-academia args))]
                 ["ror"      #(cmd-ror args)]
                 ["sopc"     #(cmd-sopc args)]
                 ["iana"     #(cmd-iana args)]
                 ["cia"      #(cmd-cia args)]
                 ["un_desa"  #(cmd-un-desa args)]]
        run     (fn [[source f]]
                  (let [log (java.io.StringWriter.)]
                    [source log (try (binding [*out* log] (f))
                                     (catch Exception e
                                       (err source ": " (.getMessage e) " (" (.getName (class e)) ")")
                                       1))]))
        results (bounded-pmap (count sources) run sources)]
    (doseq [[source log code] results]
      (println (str "--- " source (if (= 1 code) " ✗ failed" " ✓ OK") " ---"))
      (run! println (take-last 10 (remove str/blank? (str/split-lines (str log))))))
    (if (some #{1} (concat built (map peek results))) 1 0)))
