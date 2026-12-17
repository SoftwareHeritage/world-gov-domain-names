#!/usr/bin/env bb
;; detect-from-directories -- harvest the official directories of public
;; bodies (Babashka).
;;
;; Fetches the machine-readable per-country directories of public bodies
;; listed in data/sources_domains.yaml of swh-sopc-data-sources (SOPC_DIR):
;; an entry carrying a 'harvest:' spec, or a list of them, is fetched
;; from its 'api:' or 'data:' URL, which must be a single one. Each spec
;; belongs to one channel, and each channel is one command writing one
;; kind of file:
;;   registry    countries/<c>/sources/<registry>/registered.csv --
;;               authoritative central scoping (organisation-form filter,
;;               federal-only export): the domains are confirmed
;;               directly. host_filter guards against off-TLD entries (a
;;               stray sites.google.com must never become a confirmed
;;               root).
;;   candidates  countries/<c>/sources/directory/orgs.csv -- mixed levels
;;               or types without a reliable marker: the hosts feed
;;               proposed.csv with a strong score bonus and the
;;               'directory' source tag; curation decides
;; A country has at most one registry spec per registry name (two would
;; write the same file); its candidates specs, as many as it has
;; directories, are merged into one orgs.csv. It lives apart only to
;; keep pipeline.clj lean; pipeline.clj consumes its outputs.
;;
;; The keys of a spec, snake_case in the YAML; 'format' picks the
;; fetcher and the keys it reads:
;;   csv         name_col website_col, optional encoding (default
;;               UTF-8), separator (default ","), col_filters
;;   xlsx        name_col website_col, optional col_filters and sheet
;;               (default 1: the file xl/worksheets/sheet<n>.xml; header
;;               on the first row)
;;   json        items_path ([] for a top-level array) name_field
;;               website_field, optional item_filters, query_params and
;;               website_json_key (the website field is a JSON-encoded
;;               list of objects, the website under that key)
;;   json_pages  the same, a 'page' query parameter added (from 0 until
;;               an empty page)
;;   xml         org_tag name_tag url_tag, optional type_tag type_filter
;;   govuk       content_url (gov.uk organisations API)
;;   ptv         detail_url type_filter (Suomi.fi PTV API)
;;   html_links  heading_tag, optional pages (paths appended to the URL,
;;               one page each): every heading_tag element opens a
;;               section named after its text, whose http(s) links are
;;               its websites; a page is read up to its </main>
;; Every format takes the optional host_filter, exclude_name,
;; registrable (true: hosts cut to their registrable domain) and
;; cut_filter (with registrable: a host deeper than its registrable
;; domain is cut only when it matches, dropped otherwise, as it may sit
;; on a shared provider). Regexes are strings, compiled at load: the
;; filters (col_filters and item_filters as [column-or-field, regex]
;; pairs, type_filter, host_filter, exclude_name, cut_filter) match
;; with re-find.
;;
;; Usage: bb scripts/detect-from-directories.clj registry|candidates [C…]
;;        bb scripts/detect-from-directories.clj harvest   (both, every spec)
;;
;; Environment variables: SOPC_DIR (default ../swh-sopc-data-sources).

(ns detect-from-directories
  (:require [common :refer :all]
            [babashka.fs :as fs]
            [clj-yaml.core :as yaml]
            [clojure.data.csv :as csv]
            [clojure.data.xml :as xml]
            [clojure.java.io :as io]
            [clojure.string :as str]))

;; ---------------------------------------------------------------------------
;; Specs (sources_domains.yaml of swh-sopc-data-sources)
;; ---------------------------------------------------------------------------

(defn- kebab
  "The keyword of a snake_case YAML string: name_col -> :name-col. Pure."
  [s]
  (keyword (str/replace (str (cond-> s (keyword? s) name)) "_" "-")))

(defn- snake
  "The snake_case YAML name of a kebab keyword: :name-col -> name_col. Pure."
  [k]
  (str/replace (name k) "-" "_"))

(def ^:private format-keys
  "{format {:required [key …] :optional [key …]}}: the keys each fetcher
  reads, besides common-keys."
  (let [json {:required [:items-path :name-field :website-field]
              :optional [:item-filters :query-params :website-json-key]}]
    {:csv        {:required [:name-col :website-col]
                  :optional [:encoding :separator :col-filters]}
     :xlsx       {:required [:name-col :website-col] :optional [:col-filters :sheet]}
     :json       json
     :json-pages json
     :xml        {:required [:org-tag :name-tag :url-tag] :optional [:type-tag :type-filter]}
     :govuk      {:required [:content-url]}
     :ptv        {:required [:detail-url :type-filter]}
     :html-links {:required [:heading-tag] :optional [:pages]}}))

(def ^:private common-keys
  #{:channel :registry :format :host-filter :exclude-name :registrable :cut-filter})

(defn- regex-problem
  "Why the string s does not compile as a regex, nil when it does. Pure."
  [s]
  (try (re-pattern s) nil
       (catch Exception e (first (str/split-lines (str (.getMessage e)))))))

(defn- shape-problem
  "Why the value v of the spec key k has not the shape the fetchers
  read, nil when it has: a list of strings, a map, a list of [string
  string] pairs, a boolean, a positive integer, else a string. Pure."
  [k v]
  (case k
    (:items-path :pages) (when-not (and (sequential? v) (every? string? v))
                           "must be a list of strings")
    :query-params (when-not (map? v) "must be a map")
    (:col-filters :item-filters)
    (when-not (and (sequential? v)
                   (every? #(and (sequential? %) (= 2 (count %)) (every? string? %)) v))
      "must be a list of [column-or-field, regex] pairs")
    :registrable  (when-not (boolean? v) "must be true or false")
    :sheet        (when-not (pos-int? v) "must be a positive integer")
    (when-not (string? v) "must be a string")))

(defn- spec-problems
  "The problems of a harvest spec as read from sources-yaml, its keys
  kebab keywords: a channel, format or key unknown, a required key
  missing, a value of the wrong shape, a regex that does not compile.
  Empty when it is valid. Pure."
  [spec]
  (let [channel (kebab (:channel spec))
        format  (kebab (:format spec))
        {:keys [required optional]} (format-keys format)
        known   (into common-keys (concat required optional))
        shapes  (into {} (for [[k v] spec
                               :when (known k)
                               :let [p (shape-problem k v)]
                               :when p]
                           [k p]))]
    (concat
     (when-not (#{:registry :candidates} channel)
       [(str "channel '" (:channel spec) "' is neither registry nor candidates")])
     (when (and (= :registry channel) (empty? (str (:registry spec))))
       ["a registry spec needs a registry"])
     (if-not (format-keys format)
       [(str "format '" (:format spec) "' is none of "
             (str/join ", " (map snake (keys format-keys))))]
       (concat
        (for [k required :when (nil? (get spec k))]
          (str "format " (snake format) " needs " (snake k)))
        (for [k (keys spec) :when (not (known k))]
          (str "unknown key " (snake k) " for format " (snake format)))))
     (for [[k p] (sort-by key shapes)] (str (snake k) " " p))
     ;; the regexes, of the keys whose shape is right
     (for [[k re] (concat (for [k [:host-filter :exclude-name :type-filter :cut-filter]
                                :when (and (get spec k) (not (shapes k)))]
                            [k (get spec k)])
                          (for [k [:col-filters :item-filters]
                                :when (and (get spec k) (not (shapes k)))
                                [_ re] (get spec k)]
                            [k re]))
           :let [why (regex-problem re)]
           :when why]
       (str (snake k) ": " why)))))

(defn- compile-spec
  "A harvest spec, valid per spec-problems and its keys kebab keywords,
  made ready for the fetchers: the channel and format kebab keywords,
  the JSON fields keywords (parse-json keywordizes), the regex strings
  compiled, the separator string turned into a char, the query
  parameters strings, :url the fetched URL and :source its host. Pure."
  [spec url]
  (let [pairs (fn [f ps] (mapv (fn [[k re]] [(f k) (re-pattern re)]) ps))]
    (reduce-kv (fn [m k f] (cond-> m (some? (get m k)) (update k f)))
               (assoc spec :url url :source (extract-host url))
               {:channel          kebab
                :format           kebab
                :items-path       #(mapv keyword %)
                :name-field       keyword
                :website-field    keyword
                :website-json-key keyword
                :query-params     #(update-vals (update-keys % name) str)
                :host-filter      re-pattern
                :exclude-name     re-pattern
                :cut-filter       re-pattern
                :type-filter      re-pattern
                :col-filters      #(pairs str %)
                :item-filters     #(pairs keyword %)
                :separator        first})))

(defn- spec-file
  "[channel registry] of a compiled spec: the file it writes,
  sources/<registry>/registered.csv for a registry spec,
  sources/directory/orgs.csv (registry nil) for a candidates one. Pure."
  [{:keys [channel registry]}]
  [channel (when (= :registry channel) (str registry))])

(defn- entry-urls
  "The 'api:' and 'data:' URLs of a sources-yaml entry. Pure."
  [entry]
  (filter #(seq (str %)) (flatten [(get entry "api") (get entry "data")])))

(defn- parse-specs
  "{:specs {country_dir [spec …]} :rejected [channel …] :problems [msg …]}
  of the 'harvest:' specs of parsed, a sources-yaml read as {iso2
  {section [entry …]}}, by-iso2 the {ISO2 country_dir}: each spec
  compiled and carrying its :iso2. A spec is rejected, with a problem,
  when its entry has no single api/data URL, its country no
  country_dir, or spec-problems finds any; the registry specs of a
  country writing one file twice too (spec-file). :rejected holds the
  channel of each rejected spec, as read (an invalid one included).
  Pure."
  [parsed by-iso2]
  (let [checked (for [[iso2 sections] parsed
                      [_ entries] sections
                      entry entries
                      :let [h (get entry "harvest")]
                      :when h
                      raw (if (sequential? h) h [h])
                      :let [spec (when (map? raw) (update-keys raw kebab))
                            dir  (by-iso2 iso2)
                            urls (entry-urls entry)
                            problems (concat
                                      (when-not (= 1 (count urls))
                                        [(str (count urls) " api/data URLs, a harvest spec needs one")])
                                      (when-not dir ["no country_dir"])
                                      (if spec
                                        (spec-problems spec)
                                        ["harvest must be a map, or a list of maps"]))]]
                  (if (seq problems)
                    {:rejected (kebab (:channel spec))
                     :problems (for [p problems]
                                 (str iso2 " '" (get entry "name") "': " p))}
                    {:dir dir :spec (assoc (compile-spec spec (first urls)) :iso2 iso2)}))
        by-dir  (reduce (fn [m {:keys [dir spec]}] (update m dir (fnil conj []) spec))
                        (sorted-map) (filter :spec checked))
        doubled (for [[dir specs] by-dir
                      [file n] (frequencies (map spec-file (filter #(= :registry (:channel %)) specs)))
                      :when (< 1 n)]
                  [dir file n])
        drop?   (set (for [[dir file] doubled] [dir file]))]
    {:specs    (into (sorted-map)
                     (for [[dir specs] by-dir
                           :let [kept (vec (remove #(drop? [dir (spec-file %)]) specs))]
                           :when (seq kept)]
                       [dir kept]))
     :rejected (into (vec (keep :rejected checked))
                     (mapcat (fn [[_ [channel] n]] (repeat n channel)) doubled))
     :problems (concat (mapcat :problems checked)
                       (for [[dir [channel registry] n] doubled]
                         (str dir " has " n " " (name channel) " specs"
                              (when registry (str " of registry " registry)))))}))

(def directory-specs
  "{:specs {country_dir [spec …]} :rejected [channel …]} of parse-specs
  over the 'harvest:' specs of sources-yaml, each problem reported once
  on ERR. No specs, with an error, without the file."
  (delay
    (if-not (fs/exists? sources-yaml)
      (do (err "ERR: " sources-yaml " not found (set SOPC_DIR)")
          {:specs {} :rejected []})
      (let [{:keys [problems] :as parsed}
            (parse-specs (yaml/parse-string (slurp sources-yaml) :keywords false)
                         (into {} (for [[dir row] @governments] [(get row "iso2") dir])))]
        (doseq [p problems] (err "ERR: " sources-yaml ": " p))
        (dissoc parsed :problems)))))

(defn- channel-specs
  "[country_dir spec] pairs of the specs of channel, sorted by country."
  [channel]
  (for [[dir specs] (:specs @directory-specs)
        spec specs
        :when (= channel (:channel spec))]
    [dir spec]))

;; ---------------------------------------------------------------------------
;; Fetchers, one per :format
;; ---------------------------------------------------------------------------

(defn- table->rows
  "[[name website] …] of a table (header row then data rows, strings),
  keeping the rows matching every [column regex] of :col-filters. nil
  on an empty table or a missing column (name, website or a filtered
  one: a renamed filter column must not let every row through)."
  [{:keys [name-col website-col col-filters]} [header & rows]]
  (let [;; a UTF-8 BOM would glue itself to the first header cell
        idx     (zipmap (map #(str/replace (str %) "\uFEFF" "") header) (range))
        name-i  (get idx name-col)
        web-i   (get idx website-col)
        filters (for [[col re] col-filters] [(get idx col) re])
        cell    (fn [r i] (str/trim (or (nth r i nil) "")))]
    (when (and header name-i web-i (every? first filters))
      (for [r rows
            :let [web (cell r web-i)]
            :when (and (seq web)
                       (every? (fn [[i re]] (re-find re (cell r i))) filters))]
        [(cell r name-i) web]))))

(defn- directory-fetch-csv
  "[[name website] …] of a CSV directory export, decoded per :encoding
  and filtered by table->rows. nil on a fetch failure."
  [{:keys [url encoding separator] :as spec}]
  (when-let [body (curl-get-bytes url)]
    (table->rows spec (csv/read-csv (String. ^bytes body (or encoding "UTF-8"))
                                    :separator (or separator \,)))))

(defn- xml-texts
  "The text contents of the descendants of el tagged tag-name
  (namespace ignored)."
  [el tag-name]
  (for [node (tree-seq :content :content el)
        :when (and (map? node) (= tag-name (name (:tag node))))
        s (:content node)
        :when (string? s)]
    s))

(defn- xml-children
  "The child elements of el tagged tag-name (namespace ignored)."
  [el tag-name]
  (filter #(and (map? %) (= tag-name (name (:tag %)))) (:content el)))

(defn- xlsx-rows
  "The rows of the sheet-th sheet (xl/worksheets/sheet<n>.xml) of the
  .xlsx file at path, as vectors of strings placed by column letter
  (shared strings resolved, \"\" for the cells left out). nil without
  that sheet."
  [path sheet-n]
  (let [dir (fs/create-temp-dir)]
    (try
      (fs/unzip path dir)
      (let [part   (fn [& names]
                     (let [f (apply fs/file dir "xl" names)]
                       (when (fs/exists? f) (xml/parse-str (slurp f)))))
            shared (mapv #(apply str (xml-texts % "t"))
                         (xml-children (part "sharedStrings.xml") "si"))
            value  (fn [c]
                     (let [v (first (xml-texts c "v"))]
                       (case (get-in c [:attrs :t])
                         "s"         (get shared (some-> v parse-long) "")
                         "inlineStr" (apply str (xml-texts c "t"))
                         (or v ""))))
            ;; "AB12" -> 27
            column (fn [c]
                     (dec (reduce #(+ (* 26 %1) (- (int %2) 64)) 0
                                  (re-find #"^[A-Z]+" (get-in c [:attrs :r] "A")))))]
        (when-let [sheet (part "worksheets" (str "sheet" sheet-n ".xml"))]
          (vec (for [row (tree-seq :content :content sheet)
                     :when (and (map? row) (= "row" (name (:tag row))))]
                 (reduce (fn [v c]
                           (let [i (column c)]
                             (assoc (into v (repeat (- (inc i) (count v)) "")) i (value c))))
                         [] (xml-children row "c"))))))
      (finally (fs/delete-tree dir)))))

(defn- directory-fetch-xlsx
  "[[name website] …] of an XLSX directory export (its :sheet, the
  first by default, header on the first row), filtered by table->rows.
  nil on a fetch failure."
  [{:keys [url sheet] :as spec}]
  (let [tmp (fs/create-temp-file {:suffix ".xlsx"})]
    (try (when (curl-download! url tmp) (table->rows spec (xlsx-rows tmp (or sheet 1))))
         (finally (fs/delete-if-exists tmp)))))

(defn- json-items->rows
  "[[name website] …] of JSON items, keeping those matching every
  [field regex] of :item-filters. With :website-json-key, the website
  field is a JSON-encoded list of objects: one row per object, its
  website under that key."
  [{:keys [name-field website-field website-json-key item-filters]} items]
  (for [it items
        :when (every? (fn [[k re]] (re-find re (str (get it k)))) item-filters)
        web (if website-json-key
              (map #(get % website-json-key)
                   (parse-json (get it website-field)))
              [(get it website-field)])
        :when (seq (str web))]
    [(str (get it name-field)) (str web)]))

(defn- directory-fetch-json
  "[[name website] …] of a JSON document listing every organisation
  under :items-path ([] for a top-level array), fetched with the
  optional :query-params. nil on a fetch failure or an empty list."
  [{:keys [url items-path query-params] :as spec}]
  (seq (json-items->rows spec (get-in (http-get-json url {:timeout 120 :query-params query-params})
                                      items-path))))

(defn- fetch-pages
  "The items, (items-of answer), of the JSON pages of url from page
  start on, until an empty page or the last one when (count-of answer)
  tells. nil when a page could not be fetched or read: a missing page
  must not pass for the last one; nil too when a page repeats the one
  before, as an API that ignores the page number would never end."
  [url query-params start items-of count-of]
  (loop [page start acc [] before nil]
    (when-let [answer (http-get-json url {:query-params (assoc query-params "page" (str page))})]
      (let [items (items-of answer)
            n     (count-of answer)]
        (cond
          (and (seq items) (= items before))        (err "ERR: " url " repeats page " page)
          (or (empty? items) (and n (>= page n)))   (seq (into acc items))
          :else                                     (recur (inc page) (into acc items) items))))))

(defn- directory-fetch-json-pages
  "[[name website] …] of a paginated JSON API (a 'page' query parameter
  added to :query-params). nil when a page fails or none has an item."
  [{:keys [url items-path query-params] :as spec}]
  (seq (json-items->rows spec (fetch-pages url query-params 0 #(get-in % items-path) (constantly nil)))))

(defn- directory-fetch-xml
  "[[name website] …] of an XML directory dump: the :org-tag elements
  with a :type-tag text matching :type-filter, their :name-tag and
  first :url-tag texts. nil on a fetch failure."
  [{:keys [url org-tag name-tag type-tag url-tag type-filter]}]
  (let [tmp (fs/create-temp-file)]
    (try
      (when (curl-download! url tmp)
        (with-open [r (io/reader (fs/file tmp))]
          (doall
           (for [org (tree-seq :content :content (xml/parse r))
                 :when (and (map? org) (= org-tag (name (:tag org))))
                 :let [types (xml-texts org type-tag)]
                 :when (or (nil? type-filter)
                           (some #(re-find type-filter %) types))
                 :let [org-name (first (xml-texts org name-tag))
                       web (first (xml-texts org url-tag))]
                 :when (seq (str web))]
             [(str org-name) web]))))
      (finally (fs/delete-if-exists tmp)))))

(defn- directory-fetch-govuk
  "[[name website] …] of the 'exempt' organisations of the gov.uk
  register (:url, paginated), each website read from its :content-url
  page; nil when a listing page fails or the listing is empty."
  [{:keys [url content-url]}]
  (when-let [orgs (fetch-pages url {} 1 :results :pages)]
    (let [exempt (filter #(= "exempt" (get-in % [:details :govuk_status])) orgs)]
      (err "  " (count exempt) " exempt organisations; fetching their external URLs (one call each)")
      (doall
       (for [{:keys [title details] fmt :format} exempt
             :let [url (get-in (http-get-json (str content-url (:slug details)))
                               [:details :organisation_govuk_status :url])
                   _ (Thread/sleep 200)]
             :when (seq (str url))]
         [(str title (when (seq (str fmt)) (str " (" fmt ")"))) url])))))

(defn- html-text
  "The text of an HTML fragment: tags dropped, &amp; and &nbsp;
  decoded, blanks collapsed. Pure."
  [s]
  (-> s
      (str/replace #"<[^>]*>" " ")
      (str/replace #"&nbsp;|&#160;" " ")
      (str/replace "&amp;" "&")
      (str/replace #"\s+" " ")
      str/trim))

(defn- html-section-links
  "[[name website] …] of an HTML page: each heading-tag element opens a
  section named after its text, and every http(s) link up to the next
  one is a website of it. The page is cut at its </main> when it has
  one: the footer and its social links fall outside. Pure."
  [heading-tag html]
  (let [body  (first (str/split html #"(?i)</main>" 2))
        m     (re-matcher (re-pattern (str "(?is)<" heading-tag "\\b[^>]*>(.*?)</"
                                           heading-tag ">"))
                          body)
        heads (loop [acc []]
                (if (.find m)
                  (recur (conj acc [(.end m) (.start m) (html-text (.group m 1))]))
                  acc))
        stops (concat (map second (rest heads)) [(count body)])]
    (for [[[end _ org-name] stop] (map vector heads stops)
          [_ href] (re-seq #"(?i)href=\"(https?://[^\"]+)\"" (subs body end stop))]
      [org-name href])))

(defn- directory-fetch-html-links
  "[[name website] …] of a directory published as HTML pages, :url
  itself or :url followed by each of :pages, read by
  html-section-links. nil when a page fails or none yields a link."
  [{:keys [url pages heading-tag]}]
  (let [htmls (doall (for [p (or (seq pages) [""])]
                       (http-get (str url p) {:timeout 60})))]
    (when (every? some? htmls)
      (seq (mapcat #(html-section-links heading-tag %) htmls)))))

(defn- directory-hosts
  "{host {:n mentions :names #{…}}} of [name website] rows, keeping the
  hosts matching :host-filter and dropping the names matching
  :exclude-name (both optional). With :registrable, each host is cut
  to its registrable domain first (engees.unistra.fr -> unistra.fr),
  and with :cut-filter, a deeper host not matching it is dropped."
  [{:keys [host-filter exclude-name registrable cut-filter]} rows]
  (reduce (fn [m [org-name web]]
            (let [host (extract-host web)
                  reg  (when (and registrable host) (parent-domain host))
                  h    (cond (not registrable)                      host
                             (or (= reg host) (nil? cut-filter)
                                 (re-find cut-filter (str host)))   reg)]
              (if (and h (valid-hostname? h)
                       (or (nil? host-filter) (re-find host-filter h))
                       (or (nil? exclude-name)
                           (not (re-find exclude-name (str org-name)))))
                (-> m
                    (update-in [h :n] (fnil inc 0))
                    (update-in [h :names] (fnil conj (sorted-set))
                               (single-line org-name)))
                m)))
          {} rows))

(defn- directory-fetch-ptv
  "[[name website] …] of the Finnish Service Catalogue (PTV): the ids
  of the paginated :url, then the records by 100 from :detail-url,
  kept when their organizationType matches :type-filter (Finnish name,
  first web page); nil when a page fails."
  [{:keys [url detail-url type-filter]}]
  (when-let [ids (seq (map :id (fetch-pages url {} 1 :itemList :pageCount)))]
    (err "  " (count ids) " organisations; fetching their records (100 per call)")
    (let [batches (doall (for [chunk (partition-all 100 ids)
                               :let [_ (Thread/sleep 200)]]
                           (http-get-json (str detail-url (str/join "," chunk)) {:timeout 90})))]
      (when (every? some? batches)
        (for [{names :organizationNames :as org} (apply concat batches)
              :when (re-find type-filter (str (:organizationType org)))
              :let [web (some-> org :webPages first :url)]
              :when (seq (str web))]
          [(str (or (some #(when (= "fi" (:language %)) (:value %)) names)
                    (:value (first names))))
           web])))))

(defn- directory-fetch
  "Fetch the [name website] rows of a spec per its :format; nil on failure."
  [{:keys [format] :as spec}]
  (case format
    :csv        (directory-fetch-csv spec)
    :xlsx       (directory-fetch-xlsx spec)
    :json       (directory-fetch-json spec)
    :json-pages (directory-fetch-json-pages spec)
    :xml        (directory-fetch-xml spec)
    :govuk      (directory-fetch-govuk spec)
    :ptv        (directory-fetch-ptv spec)
    :html-links (directory-fetch-html-links spec)))

(defn- write-registry!
  "Write hosts as central domains of sources/<registry>/registered.csv,
  and return its path."
  [country {:keys [registry]} hosts]
  (write-registered! country registry (for [h (keys hosts)] [h "central"]))
  (registered-file country registry))

(defn- write-candidates!
  "Write hosts to sources/directory/orgs.csv (hostname,mentions,evidence,
  cut at 150 characters), and return its path."
  [country _ hosts]
  (let [out (country-src country "directory" "orgs.csv")]
    (write-csv-file out ["hostname" "mentions" "evidence"]
                    (for [[h {:keys [n names]}] (sort-by key hosts)
                          :let [evidence (str/join " | " names)]]
                      [h (str n) (if (> (count evidence) 150) (str (subs evidence 0 147) "...") evidence)]))
    out))

(defn- harvest-file!
  "Fetch the specs of a country writing one file and write their hosts
  merged (mentions summed, names joined) with write!. A failed fetch,
  or no host at all -- a broken fetch, not an empty country -- leaves
  the file untouched: :fail."
  [write! country specs]
  (let [fetched (doall (for [{:keys [source] :as spec} specs]
                         [spec (or (directory-fetch spec)
                                   (err "ERR: could not fetch the " country " directory (" source ")"))]))
        hosts   (apply merge-with (fn [a b] {:n (+ (:n a) (:n b)) :names (into (:names a) (:names b))})
                       (for [[spec rows] fetched] (directory-hosts spec rows)))]
    (if (or (some (comp nil? second) fetched) (empty? hosts))
      (do (err "ERR: " country ": no complete host list from "
               (str/join ", " (distinct (map :source specs))) "; file left untouched")
          :fail)
      (println (str country ": " (count hosts) " hosts -> " (write! country (first specs) hosts)
                    " (" (reduce + (map (comp count second) fetched)) " orgs listed)")))))

(defn- rejected-specs
  "The number of rejected specs of channel, those of no valid channel
  included: either may be one of them."
  [channel]
  (count (filter #(or (= channel %) (not (#{:registry :candidates} %)))
                 (:rejected @directory-specs))))

(defn- harvest-channel!
  "harvest-file! over the files of one channel, those of args
  (country_dirs or ISO3 codes) or all. 1 on a channel without specs, a
  country outside the channel (before any fetch), a failed file, and
  over every spec on a rejected spec of the channel (after the others
  are fetched), 0 otherwise."
  [channel write! args]
  (let [specs    (channel-specs channel)
        targets  (when (seq args) (scoped-countries args))
        unknown  (remove (set (map first specs)) targets)
        rejected (if (empty? args) (rejected-specs channel) 0)]
    (cond
      (and (seq args) (nil? targets)) 1

      (or (empty? specs) (seq unknown))
      (do (err "ERR: no " (name channel) " directory spec"
               (if (seq unknown) (str " for: " (str/join ", " unknown)) (str " in " sources-yaml)))
          1)

      :else
      (let [files  (group-by (fn [[country spec]] [country (spec-file spec)]) specs)
            failed (doall (for [[[country] pairs] (sort-by (comp str key) files)
                                :when (or (nil? targets) (some #{country} targets))
                                :when (= :fail (harvest-file! write! country (map second pairs)))]
                            country))]
        (when (pos? rejected)
          (err "ERR: " rejected " " (name channel) " spec(s) rejected, see above"))
        (if (or (seq failed) (pos? rejected)) 1 0)))))

(defn cmd-registry
  "Confirm the domains of the authoritative directories:
  sources/<registry>/registered.csv."
  [args] (harvest-channel! :registry write-registry! args))

(defn cmd-candidates
  "Propose the hosts of the mixed directories: sources/directory/orgs.csv."
  [args] (harvest-channel! :candidates write-candidates! args))

(defn cmd-harvest
  "registry then candidates over every spec; refuse a country argument."
  [args]
  (if (seq args)
    (do (err "ERR: harvest takes no country; use 'registry [C…]' or 'candidates [C…]'") 1)
    (if (some #{1} [(cmd-registry []) (cmd-candidates [])]) 1 0)))

;; ---------------------------------------------------------------------------
;; Dispatcher
;; ---------------------------------------------------------------------------

(defn- specs-of [channel]
  (distinct (for [[dir {:keys [registry]}] (channel-specs channel)]
              (cond-> dir (= :registry channel) (str ":" registry)))))

(defn usage []
  (println "Usage: bb scripts/detect-from-directories.clj <command> [C…]")
  (println)
  (println "  registry [C…]    authoritative directories -> sources/<registry>/registered.csv (confirmed domains)")
  (println "  candidates [C…]  mixed directories -> sources/directory/orgs.csv (fed to proposed.csv)")
  (println "  harvest          registry + candidates, every spec")
  (println)
  (println (str "registry specs:   " (str/join " " (specs-of :registry))))
  (println (str "candidates specs: " (str/join " " (specs-of :candidates)))))

(def commands {"registry"   cmd-registry
               "candidates" cmd-candidates
               "harvest"    cmd-harvest})

;; Run only as a script (bb scripts/detect-from-directories.clj …), not
;; when load-file'd from a REPL: the hyphen in the file name keeps the
;; namespace out of require anyway.
(when (= *file* (System/getProperty "babashka.file"))
  (dispatch commands usage *command-line-args*))
