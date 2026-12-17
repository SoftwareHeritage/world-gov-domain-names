#!/usr/bin/env bb
;; world-gov-domain-names -- full pipeline (Babashka).
;;
;; Four phases (collect, enrich, build, report), each chaining targeted
;; commands in dependency order; every targeted command writes one kind
;; of file. scripts/README.org documents the commands, the files and the
;; environment variables; `bb pipeline help` lists them.

(ns pipeline
  (:require [common :refer :all]
            [enrich :as enrich]
            [registries :as registries]
            [indegree :as indegree]
            [babashka.http-client :as http]
            [babashka.fs :as fs]
            [babashka.process :as proc]
            [clojure.string :as str]))

(defn- probes-fn
  "The function f of probes.clj, loaded on first use: only the commands
  that probe or fetch load the datalevin pod it needs, not check."
  [f]
  (requiring-resolve (symbol "probes" (name f))))

;; ===========================================================================
;;  Harvest files -- countries/<c>/sources/harvest/<root>.csv
;; ===========================================================================
;;
;; One file per harvested root domain, one column subdomain: every host
;; crt.sh ever saw under the root, the root's apex included. The HTTPS
;; probe and the MX lookup of each host live in data/.db (probes.clj).
;; Harvesting a root is a choice distinct from confirming it: `fetch
;; <root>` creates the file of a confirmed central or central-1 domain (a
;; harvest root, see common/harvest-roots); harvest roots without a file
;; (registry roots, mostly) only get their apex probed. local rows are
;; never harvested.

(def harvest-header ["subdomain"])

(defn harvest-files
  "All harvest files (paths as strings), scoped to one country_dir glob."
  ([] (harvest-files "*"))
  ([country-glob]
   (->> (fs/glob "countries" (str country-glob "/sources/harvest/*.csv"))
        (map str)
        sort)))

(defn harvest-root
  "The root domain a harvest file covers: its basename."
  [file]
  (str/replace (str (fs/file-name file)) #"\.csv$" ""))

(defn harvest-file
  "Path of the harvest file of root in country_dir (existing or not)."
  [country-dir root]
  (country-src country-dir "harvest" (str root ".csv")))

(defn read-harvest
  "Hosts of a harvest file; empty when absent."
  [file]
  (for [[h] (rest (read-csv-raw file))
        :when (not (str/blank? h))]
    h))

(defn normalize-host
  "The host of a harvested name or URL: strip-url, the wildcard prefix
  aside; nil when what remains is no valid hostname."
  [s]
  (let [h (some-> (strip-url s) (str/replace #"^\*\." ""))]
    (when (valid-hostname? h) h)))

(defn write-harvest!
  "Write hosts to a harvest file: add the apex, dedupe, sort."
  [file hosts]
  (write-csv-file file harvest-header
                  (map vector (sort (set (cons (harvest-root file) hosts))))))

(defn add-hosts!
  "Merge new hosts into a harvest file."
  [file hosts]
  (write-harvest! file (concat (read-harvest file) hosts)))

(defn unharvested-roots
  "Harvest roots of a country without a harvest file."
  [country-dir]
  (remove #(fs/exists? (harvest-file country-dir %)) (harvest-roots country-dir)))

(defn resolve-harvest-files
  "Harvest file paths of the given domains: the existing files, else the
  file a confirmed central or central-1 root would have (ERR and skip
  any other domain). Every existing harvest file when args is empty."
  [args]
  (if (empty? args)
    (harvest-files)
    (vec (for [d (map str/lower-case args)
               file (or (seq (map str (fs/glob "countries" (str "*/sources/harvest/" d ".csv"))))
                        (seq (for [[c domain level] (confirmed-rows)
                                   :when (and (= domain d) (contains? harvest-levels level))]
                               (harvest-file c d)))
                        (err "ERR: '" d "' is no confirmed central or central-1 domain"
                             " -- curate it first"))]
           file))))

;; ===========================================================================
;;  collect -- fetch / retry (crt.sh)
;; ===========================================================================

(defn- crt-hosts
  "The hosts a parsed crt.sh answer names (one certificate may name
  several, one per line), normalized and distinct; nil when the answer
  is no array. Pure."
  [answer]
  (when (sequential? answer)
    (->> (map :name_value answer)
         (mapcat #(str/split-lines (str %)))
         (keep normalize-host)
         distinct)))

(defn fetch-one!
  "Fetch the subdomains of a harvest file's root from crt.sh and merge
  them into the file (crt-hosts). :ok, or :fail with nothing written --
  on a failed or unreadable answer, and on an empty one while the file
  holds no host yet."
  [file]
  (let [domain (harvest-root file)
        names  (crt-hosts (http-get-json (str "https://crt.sh/?q=%25." domain "&output=json")
                                         {:timeout 120 :retries 1}))]
    (if (or (seq names) (and names (next (read-harvest file))))
      (do (when (seq names) (add-hosts! file names))
          (println (str "OK   " domain " (" (count (read-harvest file)) " hosts"
                        (when (empty? names) ", empty answer") ")"))
          :ok)
      (do (println (str "FAIL " domain (when names " (empty answer)")))
          :fail))))

(def ^:private fetch-save-lock
  "One writer at a time: the threads of a run share the datalevin pod,
  and each save opens and closes its connection."
  (Object.))

(defn- recorded-fetch!
  "[file outcome] of (fetch file), the outcome recorded in data/.db at
  once: an interrupted run keeps what it fetched, and retry replays the
  roots whose last fetch failed."
  [fetch file]
  (let [outcome (fetch file)]
    (locking fetch-save-lock
      ((probes-fn 'save-fetches!) {(harvest-root file) outcome}))
    [file outcome]))

(defn fetch-all!
  "fetch-one! over the harvest files of args -- without args, every one
  whose root is due (probes/due-fetches) -- recording each outcome as
  it comes: [[file :ok|:fail]…]."
  [args]
  (let [files (resolve-harvest-files args)
        due   (set ((probes-fn 'due-fetches) (map harvest-root files)))
        files (if (seq args) files (filter (comp due harvest-root) files))]
    (bounded-pmap (env-int "PARALLEL" 4) #(recorded-fetch! fetch-one! %) files)))

(defn cmd-fetch [args]
  (if (some #(= :fail (second %)) (fetch-all! args)) 1 0))

(defn retry-one!
  "fetch-one! up to three times, with a growing pause: :ok or :fail."
  [file]
  (loop [attempt 1]
    (let [outcome (fetch-one! file)]
      (if (or (= :ok outcome) (= attempt 3))
        outcome
        (do (Thread/sleep (* attempt 5000))
            (recur (inc attempt)))))))

(defn cmd-retry [args]
  (let [domains (if (seq args) args ((probes-fn 'failed-fetches)))]
    (if (empty? domains)
      (do (err "No failed fetch in data/.db (and no argument provided).") 1)
      (let [files   (resolve-harvest-files (vec domains))
            results (bounded-pmap (env-int "PARALLEL" 2) #(recorded-fetch! retry-one! %) files)]
        (if (some #(= :fail (second %)) results) 1 0)))))

;; ===========================================================================
;;  collect -- normalize
;; ===========================================================================

(defn split-nested
  "Split the hosts of a harvest root among root and the deeper
  harvested roots of its country (a set): {root hosts…}, each host under
  the longest root it sits on (the apex of a deeper root included). Pure."
  [root deeper hosts]
  (group-by #(or (some deeper (host-suffixes %)) root) hosts))

(defn cmd-normalize
  "Clean every harvest file (normalize-host) and move each
  host into the file of its longest harvested root in the country: the
  hacienda.gob.es hosts of gob.es.csv go to hacienda.gob.es.csv."
  [_]
  (doseq [c (country-dirs)
          :let [files (harvest-files c)
                roots (map harvest-root files)]
          file files
          :let [root    (harvest-root file)
                deeper  (set (filter #(str/ends-with? % (str "." root)) roots))
                rows    (read-harvest file)
                by-root (split-nested root deeper (keep normalize-host rows))
                moved   (dissoc by-root root)]]
    (doseq [[r rs] moved] (add-hosts! (harvest-file c r) rs))
    (write-harvest! file (get by-root root []))
    (println (str "[" root "] " (count rows) " -> " (count (read-harvest file))
                  (when (seq moved)
                    (str ", " (reduce + (map count (vals moved))) " moved under "
                         (str/join ", " (sort (keys moved)))))))))

;; ===========================================================================
;;  wayback -- the Wayback Machine's CDX index, on demand
;; ===========================================================================
;;
;; A second harvester for the roots crt.sh leaves empty: every host the
;; Wayback Machine ever captured under the root, merged into the same
;; harvest file. Never part of `collect`: a CDX page takes ~30 s, and
;; gov.uk has 3000 of them. Paged like JustAnotherArchivist's
;; ia-cdx-search: showNumPages, then page=0..N-1 one request at a time,
;; a flat 30 s pause on any failure (the rate limit is a 302 to
;; /429.html, which http-get gives up on like any other failure).

(def wayback-cdx "https://web.archive.org/cdx/search/cdx")

(defn wayback-get
  "GET the CDX index with params: the body, or nil after five attempts
  30 s apart."
  [params]
  (loop [attempt 1]
    (or (http-get wayback-cdx {:timeout 300 :retries 1 :query-params params})
        (when (< attempt 5)
          (Thread/sleep 30000)
          (recur (inc attempt))))))

(defn wayback-hosts
  "The hosts under root of one parsed CDX page (an array of
  [original-url] rows, headed by [\"original\"]), apex included; nil when
  the page is no such array."
  [root page]
  (when (sequential? page)
    (->> (rest page)
         (keep (comp normalize-host first))
         (filter #(host-covered? % #{root})))))

(defn wayback-one!
  "Harvest a harvest file's root from the CDX index and merge the hosts
  into the file, every ten pages and at the end. :ok, or :fail on the
  first page five attempts could not fetch, or that is no JSON array."
  [file]
  (let [root   (harvest-root file)
        params {"url" root "matchType" "domain" "collapse" "urlkey" "pageSize" "100"}
        pages  (some-> (wayback-get (assoc params "showNumPages" "true")) str/trim parse-long)]
    (loop [page 0 hosts #{}]
      (let [found (when (and pages (< page pages))
                    (->> (assoc params "output" "json" "fl" "original" "page" (str page))
                         wayback-get parse-json (wayback-hosts root)))
            hosts (into hosts found)]
        (when (and pages (or (nil? found) (zero? (mod (inc page) 10)))) (add-hosts! file hosts))
        (cond
          found          (do (println (str "[" root "] page " (inc page) "/" pages " (" (count hosts) " hosts)"))
                             (recur (inc page) hosts))
          (= page pages) (do (println (str "OK   " root " (" pages " pages, " (count (read-harvest file)) " hosts)"))
                             :ok)
          :else          (do (println (str "FAIL " root " (" (if pages (str "page " (inc page) "/" pages) "page count") ")"))
                             :fail))))))

(defn cmd-wayback
  "wayback-one! over the given roots, one after the other (the CDX
  server rate-limits). Roots are required: the index is far too slow to
  sweep every harvest file."
  [args]
  (if (empty? args)
    (do (err "wayback needs one or more harvest roots (a full sweep would take days)") 1)
    (let [files (resolve-harvest-files args)]
      (cond
        (empty? files)                            1
        (some #{:fail} (mapv wayback-one! files)) 1
        :else                                     0))))

;; ===========================================================================
;;  probe, mx, probe-roots, probe-proposed -- HTTPS status and MX -> data/.db
;; ===========================================================================
;; The MX is an email signal, never a filter.

(defn https-status
  "The status code of an HTTPS HEAD of host (\"200\"), or a one-line
  error such as \"ConnectException > UnresolvedAddressException\" (the
  exception chain and its deepest message). The :timeout of the client
  stops at the headers: a server that never ends its response would
  block the run, hence the deref, which gives up after twice as long."
  [host]
  (try
    (let [timeout (* 1000 (env-int "TIMEOUT" 5))
          request (future (http/head (str "https://" host "/")
                                     {:client http-client
                                      :headers {"User-Agent" ua}
                                      :throw false
                                      :timeout timeout}))
          answer  (deref request (* 2 timeout) nil)]
      (when-not answer (future-cancel request))
      (if answer (str (:status answer)) "HttpTimeoutException: request timed out"))
    (catch Exception e
      (let [chain (take-while some? (iterate #(.getCause ^Throwable %) (or (.getCause e) e)))
            cls   (str/join " > " (distinct (map #(.getSimpleName (class %)) chain)))
            msg   (->> chain (map #(single-line (.getMessage %))) (remove str/blank?) last)]
        (str cls (when msg (str ": " msg)))))))

(defn mx-lookup
  "MX records of a host via dig, as one line (\"prio host; …\"), \"none\"
  without MX, \"dig error\" on failure: dig exits with 0 on a SERVFAIL
  too, only the DNS status tells that there is no MX."
  [host]
  (let [out (:out (try (proc/sh "dig" "+time=5" "+tries=1" "MX" host) (catch Exception _ nil)))
        mxs (map second (re-seq #"(?m)^[^;].*\sIN\s+MX\s+(\d+\s+\S+)$" (str out)))]
    (cond
      (not (re-find #"status: (?:NOERROR|NXDOMAIN)" (str out))) "dig error"
      (seq mxs) (single-line (str/join "; " mxs))
      :else     "none")))

(def ^:private probe-kinds
  "{kind [index-in-probes.clj lookup label success-pattern]}."
  {:https [0 https-status "HTTPS" #"[23]\d\d"]
   :mx    [1 mx-lookup    "MX"    #"\d.*"]})

(defn- probe-hosts!
  "Run the probes of kinds on the hosts due for them
  (probes/due-hosts) and store the results in data/.db; silent when no
  host is due. Few at a time: the hosts of a file share their name
  servers, which fail under load."
  [label hosts & kinds]
  (doseq [kind kinds
          :let [[idx lookup what success] (probe-kinds kind)
                found (into {} (bounded-pmap (env-int "PARALLEL" 6) (juxt identity lookup)
                                             ((probes-fn 'due-hosts) idx hosts)))]
          :when (seq found)]
    ((probes-fn 'save!) idx found)
    (println (str "[" label "] " what ": " (count found) " probed, "
                  (count (filter #(re-matches success %) (vals found))) " with an answer"))))

(defn- probe-harvests!
  "probe-hosts! over the harvest files of args (every one when empty)."
  [kind args]
  (doseq [f (resolve-harvest-files args)] (probe-hosts! (harvest-root f) (read-harvest f) kind)))

(defn cmd-probe [args] (probe-harvests! :https args))
(defn cmd-mx [args] (probe-harvests! :mx args))

(defn cmd-probe-roots
  "Both probes on the confirmed roots without a harvest file."
  [args]
  (iter-countries #(probe-hosts! (str % " roots") (unharvested-roots %) :https :mx) args))

(defn- read-proposed
  "The [domain level] rows of countries/<c>/proposed.csv."
  [country-dir]
  (for [[d level] (rest (read-csv-raw (str "countries/" country-dir "/proposed.csv")))
        :when (valid-hostname? d)]
    [d (or level "")]))

(defn cmd-probe-proposed
  "Both probes on the hosts of proposed.csv."
  [args]
  (iter-countries #(probe-hosts! (str % " proposed") (map first (read-proposed %)) :https :mx) args))

;; ===========================================================================
;;  build -- aggregate
;; ===========================================================================
;; Reads the harvest and the probes of data/.db (collect): run after it.

(defn country-hosts
  "[host parent_domain] rows of a country, sorted: the hosts of its
  harvest files, each once with its longest parent, plus the
  unharvested roots."
  [country-dir]
  (let [harvested (for [file (harvest-files country-dir)
                        sub  (read-harvest file)]
                    [sub (harvest-root file)])]
    (sort-by first (index-first (concat (sort-by #(- (count (second %))) harvested)
                                        (for [d (unharvested-roots country-dir)] [d d]))))))

(defn- un-entity?
  "False for the non-UN entities (Taiwan, Kosovo), kept out of the
  UN-facing files of data/."
  [country-dir]
  (not= "non_un" (government-field country-dir "un_status")))

(def public-sector-file "data/public-sector-domains.csv")
(def policy-file        "data/public-sector-domains-central+-policy.csv")

(defn cmd-aggregate
  "Write data/public-sector-domains.csv: every harvested host and the
  apex of every harvest root, whatever its probes -- it existed in DNS
  at least once (it appeared in a source like crt.sh) or is a confirmed
  root. http_status and mx are the last probes of data/.db, blank when
  not probed yet."
  [_]
  (if-not (fs/exists? "data/.db")
    ;; without the probes, every http_status and mx would be blanked
    (do (err "ERR: no data/.db: run bb pipeline collect first") 1)
    (let [probes ((probes-fn 'all-probes))
          rows   (sort-by first
                          (for [c (country-dirs)
                                :when (un-entity? c)
                                [sub parent] (country-hosts c)]
                            (into [sub parent c (or (government-field c "un_status") "member")]
                                  (get probes sub ["" ""]))))
          counts (frequencies (map #(nth % 3) rows))]
      (write-csv-file public-sector-file
                      ["subdomain" "parent_domain" "country" "un_status" "http_status" "mx"]
                      rows)
      (println (str "Wrote " public-sector-file " (" (count rows) " hosts; UN members: "
                    (get counts "member" 0) ", observers: " (get counts "observer" 0) ")")))))

(def excluded-domains
  "{country_dir #{domain…}} of every countries/<c>/excluded.csv."
  (delay (into {} (for [c (country-dirs)] [c (set (map first (read-excluded c)))]))))

(defn local-labels
  "{[country root] #{label…}} of the confirmed local domains and the
  excluded hostnames sitting directly under a confirmed central root
  (abingdon.gov.uk -> {[GBR gov.uk] #{\"abingdon\"}}): the exclude rows
  of the policy table. A root ending in ! already keeps its subtree out."
  []
  (let [central (set (for [[c d level _ subtree?] (confirmed-rows) :when (and (= level "central") subtree?)]
                       [c d]))]
    (reduce (fn [m [c d]]
              (let [[label root] (str/split d #"\." 2)]
                (cond-> m (central [c root]) (update [c root] (fnil conj #{}) label))))
            {}
            (concat (for [[c d level] (confirmed-rows) :when (= level "local")] [c d])
                    (for [[c ds] @excluded-domains, d ds] [c d])))))

;; ===========================================================================
;;  report -- propose (score the candidate hosts)
;; ===========================================================================
;; Reads the enrichment sources (wikidata, un-desa, iana, cia), the
;; link graph (indegree) and the official directories (bb directories),
;; not the probes.

(def gov-pattern
  #"(?i)(?:^|\.)(?:gov|bund|govt|gouv|governo|gobierno|kormany|hallinto|riksdag|presidencia|presidence|parlement|parlamento|parliament|admin)(?:\.|$)")

(def subdiv-pattern
  #"(?i)(?:departmental|départemental|departementale|départementale|regional|régional|state ministry|prefecture|préfecture|conseil général|general council|county council|provincial|county of|municipal|metropolitan|community of|communauté|comunidad autónoma|comunità|länder|bundesland|senate department|staatskanzlei|landtag|free state of|land of |bavaria|bavarian|bayer(?:ian|n)|saxony|saxon|sächs|hessian|hesse|hessisch|niedersä|niedersaechs|lower saxony|nordrhein|north rhine|westfalen|westphalia|baden-würt|baden-wuert|saarland|saarl|brandenburg|bremen ministry|free hanseatic|schleswig-holstein|mecklenburg|vorpommern|thüring|thuering|thuringia|rheinland-pfalz|rhineland-palatinate|hamburg ministry|hamburg(?:ische|er) (?:ministerium|behörde)|berlin senate|berlin(?:er) senat|state legislature|state senate|state assembly|state house of representatives|city council|city of|town of|village of|borough|township|county executive|school district|office of education|comune di|città metropolitana|citta metropolitana|provincia di|provincia autonoma|unione dei comuni|regione\b|azienda sanitaria|azienda usl|azienda ospedalier)")

(def federal-pattern
  #"(?i)(?:federal|national|sovereign|state of [a-z]+ federation)")

(def secondary-tlds
  {"GBR_united_kingdom" #{"scot" "wales" "im" "je" "gg" "gi" "io"}
   "DNK_denmark"        #{"fo" "gl"}
   "NLD_netherlands"    #{"aw" "cw" "sx"}
   ;; New Caledonia, French Polynesia, and Corsica's geographic TLD
   "FRA_france"         #{"nc" "pf" "corsica"}})

(defn extract-factbook-phrases
  "Split the Factbook description into phrases >= 12 chars, lowercase."
  [s]
  (when s
    (->> (-> s
             (str/replace #"\([^)]*\)" "")
             (str/replace #" or " "\n")
             (str/replace #", " "\n")
             (str/replace #";" "\n"))
         str/split-lines
         (map str/trim)
         (filter #(>= (count %) 12))
         (map str/lower-case))))

(defn score-candidate
  "Score a candidate host from 0 to 10 (the points are in
  scripts/README.org): :indegree is nil when unknown or below
  indegree/linkgraph-min-indegree, :cctld has no dot, :subnational?
  spares a host known as such the penalties, which catch entities
  *pretending* central."
  [{:keys [host wd-count label fb-phrases un-portal? cctld indegree
           directory? ror? sopc? subnational?]}]
  (cond-> (* 3 (min 2 wd-count))
    un-portal?  (+ 5)
    ;; 20+ linking government domains: as strong as the UN/DESA portal
    indegree    (+ (cond (>= indegree 20) 6, (>= indegree 10) 5, (>= indegree 5) 4, :else 3))
    ;; authoritative on the body's existence but silent on its level
    directory?  (+ 4)
    ;; ROR names a university but says nothing of its sector
    ror?        (+ 2)
    ;; the body publishes code: public, level unknown
    sopc?       (+ 3)
    (and cctld (host-covered? host #{cctld}))                          (+ 1)
    (re-find gov-pattern host)                                         (+ 1)
    (some #(str/includes? (str/lower-case label) %) fb-phrases)        (+ 2)
    (and (not subnational?) (re-find subdiv-pattern label))            (- 5)
    (and (not subnational?) (>= wd-count 3) (seq label)
         (not (re-find federal-pattern label)))                        (- 5)
    true        (-> (max 0) (min 10))))

(defn- candidate-level
  "Level of a candidate host: its Wikidata levels first, then the
  level ror gave it, then its label (subdiv-pattern means local, a
  first-level subdivision name means central-1). Blank when unknown."
  [{:keys [wd-by-host ror-by-host level1-pattern]} h label]
  (let [wd-level? (get-in wd-by-host [h :levels] #{})
        ror-level (get-in ror-by-host [h "level"])
        lower     #(if (and level1-pattern (re-find level1-pattern label)) "central-1" "local")]
    (cond
      (wd-level? "central")           "central"
      (wd-level? "central-1")         "central-1"
      (wd-level? "local")             (lower)
      (not (str/blank? ror-level))    ror-level
      (re-find subdiv-pattern label)  (lower)
      :else                           "")))

(defn- candidate-row
  "One [domain score sources name level] row of host from a
  load-candidate-ctx context. Pure."
  [{:keys [wd-by-host ac-by-host lg-by-host dir-by-host ror-by-host sopc-by-host
           un-portal-host fb-phrases cctld-primary]
    :as ctx}
   h]
  (let [{:keys [cnt labels] :or {cnt 0 labels []}} (get wd-by-host h)
        ac-cnt (get-in ac-by-host [h :cnt] 0)
        un?       (= h un-portal-host)
        linked-n  (get lg-by-host h)
        dir-info  (get dir-by-host h)
        ror-info  (get ror-by-host h)
        sopc-info (get sopc-by-host h)
        ;; past the Wikidata labels, hints for the curation when another
        ;; source is all we know
        label (or (some not-empty
                        [(str/join " | " (cond-> labels un? (conj "UN/DESA national portal")))
                         (get dir-info "evidence")
                         (get ror-info "label")
                         (get sopc-info "evidence")])
                  (when linked-n (str "Linked from " linked-n " public-sector domains"))
                  "")
        ;; each source once: the Wikidata mention count is in the score
        sources (cond-> []
                  un?                (conj "un_desa")
                  (> cnt ac-cnt)     (conj "wikidata")
                  (pos? ac-cnt)      (conj "academia")
                  linked-n           (conj "linkgraph")
                  dir-info           (conj "directory")
                  ror-info           (conj "ror")
                  sopc-info          (conj "sopc"))
        level (candidate-level ctx h label)
        score (score-candidate
                {:host h :wd-count cnt :label label :fb-phrases fb-phrases
                 :un-portal? un? :cctld cctld-primary :indegree linked-n
                 :directory? dir-info :ror? ror-info :sopc? sopc-info
                 :subnational? (contains? #{"local" "central-1"} level)})]
    [h score (str/join ";" sources) label level]))

(defn wikidata-by-host
  "{host {:cnt n :labels [..] :levels #{..}}} of the rows of a
  wikidata/central_admin.csv (type,label,website,hostname,level)."
  [rows]
  (update-vals (group-by #(nth % 3) (remove #(str/blank? (nth % 3 nil)) rows))
               (fn [rows]
                 {:cnt    (count rows)
                  :labels (vec (distinct (map second rows)))
                  :levels (set (map #(str/trim (nth % 4 "")) rows))})))

(defn load-candidate-ctx
  "What propose-candidates needs for a country: its Wikidata mentions
  and levels (academia apart too), UN/DESA portal, ccTLD, Factbook
  courts, link-graph in-degrees, directory, ror and sopc hosts,
  subdivision labels, the confirmed domains of every country and its
  excluded ones."
  [country-dir]
  (let [src     #(country-src country-dir %1 %2)
        wd-rows #(rest (read-csv-raw (src "wikidata" %)))
        ac-rows (wd-rows "academia.csv")
        ;; a file may list a host twice (two labels): the first row
        ;; wins, and universities.csv sorts the best level first
        by-host (fn [source file]
                  (index-first (map (juxt #(get % "hostname") identity) (read-csv-file (src source file)))))]
    {:wd-by-host     (wikidata-by-host (concat (wd-rows "central_admin.csv") ac-rows))
     :ac-by-host     (wikidata-by-host ac-rows)
     :lg-by-host     (into {} (for [[h row] (by-host "linkgraph" "indegree.csv")
                                    :let [n (parse-long (get row "indegree" ""))]
                                    :when (and n (>= n indegree/linkgraph-min-indegree))]
                                [h n]))
     :dir-by-host    (by-host "directory" "orgs.csv")
     :ror-by-host    (by-host "ror" "universities.csv")
     :sopc-by-host   (by-host "sopc" "hosts.csv")
     :un-portal-host (extract-host (table-field "un_desa" country-dir "national_portal"))
     :fb-phrases     (extract-factbook-phrases (table-field "cia_factbook" country-dir "judicial_highest_courts"))
     :cctld-primary  (not-empty (str/replace (table-field "iana" country-dir "cctld") #"^\." ""))
     :level1-pattern (level1-pattern (map second (read-subdivisions country-dir)))
     :known          @decided-domains
     :excluded       (get @excluded-domains country-dir #{})}))

(def parent-min-hosts
  "Candidates a registrable domain must hold for propose to suggest it,
  and to_curate.csv rows for todo to fold them into it."
  2)

(defn- most-frequent-level
  "The most frequent non-blank level of levels, \"\" when none."
  [levels]
  (if-let [ls (seq (remove str/blank? levels))]
    (key (apply max-key val (frequencies ls)))
    ""))

(defn parent-rows
  "A [domain score \"parent\" name level] row per registrable domain
  holding parent-min-hosts candidates or more, unless a candidate
  itself or covered by a confirmed or excluded domain: confirming it
  covers them at once. Score, the best of its hosts; level, their most
  frequent one. Pure."
  [rows known excluded]
  (let [candidates (set (map first rows))]
    (for [[parent hosts] (group-by #(parent-domain (first %)) rows)
          :when (and parent
                     (>= (count hosts) parent-min-hosts)
                     (not (candidates parent))
                     (not (host-covered? parent known))
                     (not (host-covered? parent excluded)))]
      [parent
       (apply max (map second hosts))
       "parent"
       (str (count hosts) " proposed hosts under it: "
            (str/join ", " (take 3 (map first (sort-by (comp - second) hosts)))))
       (most-frequent-level (map #(nth % 4) hosts))])))

(defn propose-candidates
  "Rank the hosts of a context: every valid hostname a source mentions
  that no confirmed or excluded domain covers, scored and levelled by
  candidate-row, local ones dropped, plus the parent-rows over them.
  [domain score sources name level] rows, best scores first. Pure."
  [{:keys [wd-by-host lg-by-host dir-by-host ror-by-host sopc-by-host un-portal-host known excluded] :as ctx}]
  (let [rows (->> (into #{un-portal-host}
                        (mapcat keys [wd-by-host lg-by-host dir-by-host ror-by-host sopc-by-host]))
                  (filter valid-hostname?)
                  (remove #(or (host-covered? % known) (host-covered? % excluded)))
                  (map #(candidate-row ctx %))
                  (remove #(= "local" (nth % 4))))]
    (sort-by (juxt #(- (nth % 1)) first)
             (concat rows (parent-rows rows known excluded)))))

(defn fold-todo-rows
  "Fold [domain level] rows so that none sits under another:
  a row under a listed one is left out, the decision on the higher
  domain covering it; then parent-min-hosts rows or more under one
  registrable domain give way to a row for it, level their most
  frequent one. Order kept, a folded row taking
  the place of its first host. Pure."
  [rows]
  (let [listed (set (map first rows))
        rows   (remove #(some listed (rest (host-suffixes (first %)))) rows)
        groups (group-by #(parent-domain (first %)) rows)
        fold?  #(and % (>= (count (groups %)) parent-min-hosts))]
    (->> rows
         (map (fn [[d :as row]]
                (let [p (parent-domain d)]
                  (if (fold? p)
                    [p (most-frequent-level (map second (groups p)))]
                    row))))
         distinct)))

(defn- fold-name
  "Hà Nội -> hanoi: s with its accents dropped, then normalize-name."
  [s]
  (-> (java.text.Normalizer/normalize (or s "") java.text.Normalizer$Form/NFD)
      (str/replace #"\p{M}" "")
      normalize-name))

(defn mixed-root-rows
  "[domain level] rows of the labels directly under the mixed roots of
  a country, www aside, that no decided domain is yet: label.root for
  every label of the hosts hosts-of gives for a root, level central-1
  when the label names a first-level subdivision (subdivisions, compared
  by fold-name: westerncape for Western Cape), else the level of the
  first rule of its root in roots ({root [[level regex]…]}) its label
  matches, blank otherwise. Sorted by domain. Pure."
  [roots hosts-of decided subdivisions]
  (let [level1 (set (map fold-name subdivisions))]
    (->> (for [[root rules] roots
               :let [re (re-pattern (str "(?:.*\\.)?([a-z0-9-]+)\\."
                                         (java.util.regex.Pattern/quote root)))]
               h (hosts-of root)
               :let [label (second (re-matches re h))]
               :when (and label (not= label "www"))
               :let [d (str label "." root)]
               :when (not (decided d))]
           [d (if (level1 (normalize-name label))
                "central-1"
                (or (some (fn [[level rx]] (when (re-matches rx label) level)) rules) ""))])
         distinct
         (sort-by first))))

(defn todo-country!
  "Write countries/<c>/to_curate.csv (domain,level): the
  rows of proposed.csv no decided or excluded domain covers yet, in
  the columns of curated.csv, ready to move there, folded by
  fold-todo-rows (cnr.it for its 59 subdomains; proposed.csv lists
  them all); then the mixed-root-rows of the mixed roots of the
  country, from the harvest file of the root or of the nearest
  harvested domain above it (gov.br.csv for sp.gov.br).
  Offline: refreshes the list after a curation, proposed.csv untouched."
  [country-dir]
  (let [out     (str "countries/" country-dir "/to_curate.csv")
        decided (into @decided-domains (map first (read-excluded country-dir)))
        open    (remove #(host-covered? (first %) decided) (read-proposed country-dir))
        mixed   (mixed-root-rows (update-vals (get (mixed-roots) country-dir) :label-rules)
                                 #(some->> (butlast (host-suffixes %))
                                           (map (partial harvest-file country-dir))
                                           (filter fs/exists?)
                                           first
                                           read-harvest
                                           (filter valid-hostname?))
                                 decided
                                 (map second (read-subdivisions country-dir)))
        rows    (concat (fold-todo-rows open) mixed)]
    (write-csv-file out ["domain" "level"] rows)
    (println (str "=== " country-dir " -> " out " (" (count rows) " to curate)"))))

(defn cmd-todo [args] (iter-countries todo-country! args))

(defn propose-country!
  "Write countries/<c>/proposed.csv
  (domain,level,name,score,sources): the ranked candidates, name their
  labels; then to_curate.csv (todo-country!)."
  [country-dir]
  (let [out  (str "countries/" country-dir "/proposed.csv")
        rows (for [[h sc src lbl lvl] (propose-candidates (load-candidate-ctx country-dir))]
               [h lvl lbl (str sc) src])]
    (write-csv-file out ["domain" "level" "name" "score" "sources"] rows)
    (println (str "=== " country-dir " -> " out " (" (count rows) " proposed)"))
    (todo-country! country-dir)))

(defn cmd-propose [args] (iter-countries propose-country! args))

;; ===========================================================================
;;  report -- summary (the per-country report)
;; ===========================================================================
;; Reads proposed.csv (propose), data/public-sector-domains.csv
;; (aggregate) and the country metadata of data/sources/ (enrich).

(defn- section
  "Print a section of summary.md: its title, then its lines, the nil
  ones left out."
  [title & lines]
  (println (str "## " title "\n"))
  (run! println (remove nil? lines))
  (println))

(defn- section-un-portal [country-dir un-portal collected]
  (let [host (extract-host un-portal)]
    (section "UN/DESA national portal"
             (str "- Declared: [" un-portal "](" un-portal ") (host `" host "`)")
             (if (some #(host-covered? % #{host}) collected)
               "- ✅ Covered by collected domains"
               ;; the nearest harvested root above host (gov.bd for
               ;; bangladesh.gov.bd), else its registrable domain for the message
               (if-let [harvested (some #(when (fs/exists? (harvest-file country-dir %)) %)
                                        (butlast (host-suffixes host)))]
                 (str "- ⚠️ Exact hostname not collected, but `" harvested "` is harvested (to be probed)")
                 (str "- ⚠️ ABSENT -- neither `" host "` covered nor `"
                      (harvest-file country-dir (or (parent-domain host) host)) "` present"))))))

(defn- section-cctld-anomalies [country-dir cctld collected]
  (let [extras    (get secondary-tlds country-dir #{})
        tld       #(last (str/split % #"\."))
        accept    (into (conj extras (str/replace cctld #"^\." "")) ["eu" "com" "net" "org" "int"])
        anomalies (sort (distinct (remove (comp accept tld) collected)))]
    (when (seq anomalies)
      (section "ccTLD anomalies"
               (str "Domains outside `" cctld "` (allowed: common gTLDs + `" (str/join " " extras) "`):\n")
               "```"
               (str/join "\n" (for [s (take 20 anomalies)] (str "." (tld s) " " s)))
               "```"))))

(defn summary-country!
  "Write countries/<c>/summary.md: metadata, registries, mixed roots,
  UN/DESA portal coverage, Factbook institutions, ccTLD anomalies. The
  candidates stay in proposed.csv, which would only be repeated here."
  [country-dir collected]
  (let [out        (str "countries/" country-dir "/summary.md")
        field      #(not-empty (table-field %1 country-dir %2))
        line       (fn [label v] (when v (str "- " label ": " v)))
        cctld      (field "iana" "cctld")
        un-portal  (field "un_desa" "national_portal")
        chief      (field "cia_factbook" "chief_of_state")
        courts     (field "cia_factbook" "judicial_highest_courts")
        registries (registries country-dir)
        mixed      (sort (get (mixed-roots) country-dir))]
    (spit out
          (with-out-str
            (println (str "# " country-dir " -- summary\n"))
            (section "Overview"
                     (line "UN status"
                           (get {"member"   "**Member State**"
                                 "observer" "**Observer State** (include as observer, not as member)"
                                 "non_un"   "**Not recognised by the UN** (exclude from UN-facing report)"}
                                (government-field country-dir "un_status")))
                     (when cctld
                       (line "ccTLD" (str "`" cctld "` (manager: " (or (field "iana" "manager") "?") ")")))
                     (line "UN/DESA EGDI" (field "un_desa" "egdi_rank"))
                     (line "Government type" (field "cia_factbook" "government_type"))
                     (line "Capital" (field "cia_factbook" "capital"))
                     (line "Hosts collected" (count collected)))
            (when (seq registries)
              (section "Authoritative registries"
                       "Their domains are confirmed as they are, without curation:\n"
                       (str/join "\n" (for [r registries] (str "- `" r "`: `" (registered-file country-dir r) "`")))))
            (when (seq mixed)
              (section "Mixed roots"
                       (str "These roots hold bodies of several levels: `to_curate.csv` lists every "
                            "label directly under them until `curated.csv` gives it a level "
                            "(`local` for a lower tier); a suggested level is to be checked.\n")
                       (str/join "\n" (for [[root {:keys [mixed-with]}] mixed] (str "- `" root "`: " mixed-with)))))
            (when un-portal (section-un-portal country-dir un-portal collected))
            (when (or courts chief)
              (section "Institutions named by CIA Factbook"
                       (line "Chief of state" chief)
                       (line "Head of government" (field "cia_factbook" "head_of_government"))
                       (line "Highest courts" courts)
                       "\n(institution names usable as seeds for further research)"))
            (when cctld (section-cctld-anomalies country-dir cctld collected))))
    (println (str "=== " country-dir " -> " out))))

(defn cmd-summary [args]
  (let [collected (group-by #(nth % 2) (rest (read-csv-raw public-sector-file)))]
    (iter-countries #(summary-country! % (map first (collected %))) args)))

;; ===========================================================================
;;  build -- domains (match policy table over the central+ scope)
;; ===========================================================================
;; Reads the decision files only (confirmed-rows).

(defn- label-under
  "The label of d directly under root: sp for detran.sp.gov.br under gov.br."
  [d root]
  (last (str/split (subs d 0 (- (count d) (count root) 1)) #"\.")))

(defn- prune-covered
  "Drop the [domain excl apex?] entries, apexes aside, that the nearest
  entry above covers: it is no apex and does not exclude their label.
  The longest match decides, so an exact row under a subtree takes its
  own subtree out, and an entry under it (detran.sp.gov.br under
  sp.gov.br) brings its own back in."
  [entries]
  (let [by-domain (into {} (map (juxt first identity)) entries)]
    (remove (fn [[d _ apex?]]
              (when-let [[up excl up-apex?] (some by-domain (rest (host-suffixes d)))]
                (not (or apex? up-apex? (contains? excl (label-under d up))))))
            entries)))

(defn- policy-rows
  "The [domain kind country] rows of the policy table, sorted: rows are
  the confirmed [domain country level] in scope, central first, excl the
  labels local-labels keeps out of each [country root], apexes the
  #{[country domain]} confirmed without their subdomains (a level ending
  in !). subtree (the domain and below) unless the domain is an apex
  (exact, the domain alone), exclude for a local or excluded label
  directly under a central root; a domain a subtree covers is dropped. A
  domain of several countries goes to the one confirming it highest,
  with the union of their exclusions, an apex if it is one in any. Pure."
  [rows excl apexes]
  (let [entries (prune-covered
                 (for [[d same] (group-by first rows)
                       :let [keys (for [[_ c] same] [c d])]]
                   [d (into #{} (mapcat excl) keys) (some? (some apexes keys)) (second (first same))]))
        exact   (set (for [[d _ apex?] entries :when apex?] d))]
    (sort-by (juxt first second)
             (concat (for [[d _ apex? c] entries] [d (if apex? "exact" "subtree") c])
                     ;; an exact row already keeps its own subtree out
                     (for [[d labels _ c] entries
                           ld (map #(str % "." d) labels)
                           :when (not (exact ld))]
                       [ld "exclude" c])))))

(defn cmd-domains
  "Write data/public-sector-domains-central+-policy.csv
  (domain,kind,country): the policy-rows of the confirmed central and
  central-1 domains of the UN members and observers."
  [_]
  (let [scope  (for [[_ _ level :as row] (confirmed-rows)
                     :when (and (harvest-levels level) (un-entity? (first row)))]
                 row)
        apexes (set (for [[c d _ _ subtree?] scope :when (not subtree?)] [c d]))
        rows   (sort-by (juxt first #(nth % 2)) (for [[c d level] scope] [d c level]))
        policy (policy-rows rows (local-labels) apexes)
        counts (frequencies (map #(nth % 2) rows))]
    (write-csv-file policy-file ["domain" "kind" "country"] policy)
    (println (str "Wrote " policy-file " (" (count policy) " rows: "
                  (get counts "central" 0) " central + "
                  (get counts "central-1" 0) " central-1 domains in scope)"))))

;; ===========================================================================
;;  check -- the decision files compile
;; ===========================================================================

(defn- hostname-hint
  "What to write instead of a first cell that is no hostname, as a
  clause for the check message (a pasted URL gives its host, www.
  aside); empty when there is no better guess."
  [cell]
  (if (re-find #"[;\t]" cell)
    ": separate the fields with commas"
    (if-let [host (some-> (normalize-host cell) (str/replace #"^www\." ""))]
      (str ": write " host)
      "")))

(def ^:private levels-hint
  "write central or central-1 (with its subdomains), central! or central-1! (the domain alone), or local")

(defn- row-problems
  "The problems of the decision files of a country as read, [:err msg]
  or [:warn msg] in the order of the report: anomalies are the [file
  tag x] of file-anomalies. ERR: a first cell that is no hostname, a
  blank or unknown level, two levels for a domain, a domain both
  curated and excluded. WARN: a duplicate row, an excluded row without
  a reason. Pure."
  [curated excluded anomalies]
  (concat
   (for [[file tag x] anomalies]
     (case tag
       :invalid-hostname [:err (str "'" x "' in " file " is not a hostname" (hostname-hint x)
                                    " (row dropped)")]
       :duplicate        [:warn (str x " is listed twice in " file " (first row wins)")]))
   (for [[d cell] curated :when (not (parse-level cell))]
     [:err (if (str/blank? cell)
             (str d " has no level in curated.csv: " levels-hint)
             (str d " has an unknown level '" cell "' in curated.csv: " levels-hint))])
   (for [[d rows] (group-by first curated)
         :let [lvls (distinct (map second rows))]
         :when (next lvls)]
     [:err (str d " is curated with two levels (" (str/join ", " lvls) "): keep one row")])
   (for [d (sort (filter (set (map first excluded)) (set (map first curated))))]
     [:err (str d " is in both curated.csv and excluded.csv: keep it in one")])
   (for [[d reason] excluded :when (str/blank? reason)]
     [:warn (str d " has no reason in excluded.csv")])))

(defn- coverage-problems
  "The [:warn msg] of the curated and excluded rows of a country against
  its compiled decisions: confirmed is confirmed-country, registered
  {domain [registry level-cell]} (first registry wins), harvested?
  tells whether a domain has a harvest file of its own, mixed is the
  set of the mixed roots of the country. A curated row a registry
  already lists, a curated row with its subdomains a confirmed domain
  of the same level and with its subdomains covers (unless harvested on
  its own, or directly under a mixed root, where every label gets a
  row), a local or excluded domain more than one label under a central
  root, a mixed root not confirmed central, central! or central-1!, or
  with no harvest file on it or above it.
  Pure."
  [curated excluded confirmed registered harvested? mixed]
  (let [by-domain  (into {} (map (juxt first identity)) confirmed)
        level-of   #(get-in by-domain [% 1])
        source-of  #(get-in by-domain [% 2])
        subtree-of #(get-in by-domain [% 3])]
    (concat
     (for [[d cell] curated
           :let [[r rcell] (get registered d)]
           :when (= cell rcell)]
       [:warn (str d " (" cell ") is curated but " r " already lists it")])
     ;; a confirmed domain with its subdomains covers them: a curated
     ;; row with its subdomains under such a root of the same level adds
     ;; nothing, unless it is harvested on its own or records the level
     ;; of a label of a mixed root
     (for [[d cell] curated
           :let [[level subtree?] (parse-level cell)
                 root (some #(when (by-domain %) %) (rest (host-suffixes d)))]
           :when (and subtree? root (subtree-of root) (= level (level-of root))
                      (not (harvested? d))
                      (not (and (mixed root) (= (second (host-suffixes d)) root))))]
       [:warn (str d " (" cell ") is already covered by " root
                   " (" cell ", " (source-of root) ")")])
     ;; the policy table only carves the labels directly under a central
     ;; root out of its subtree (labels-under-central); under a root
     ;; without its subdomains everything is out already
     (for [d (concat (for [[d level] confirmed :when (= level "local")] d)
                     (map first excluded))
           :let [root (some #(when (contains? harvest-levels (level-of %)) %)
                            (rest (host-suffixes d)))]
           :when (and root (= "central" (level-of root)) (subtree-of root)
                      (not= d (str (label-under d root) "." root)))]
       [:warn (str d " sits more than one label under " root
                   " -- no exclude row in the policy table")])
     ;; the labels of a mixed root come from the harvest file of the
     ;; root or above it; with its subdomains, only a central root turns
     ;; local labels into exclude rows, without them (sp.gov.br) its
     ;; labels are out until a row takes them in
     (for [root (sort mixed)
           :let [level (level-of root)
                 why   (cond
                         (not (if (subtree-of root) (= "central" level) (harvest-levels level)))
                         " is a mixed root in data/mixed-roots.csv but not confirmed central, central! or central-1!"
                         (not-any? harvested? (butlast (host-suffixes root)))
                         " is a mixed root in data/mixed-roots.csv with no harvest file on it or above it: run bb pipeline fetch")]
           :when why]
       [:warn (str root why)]))))

(defn- country-problems
  "Every problem of the decision files of country c, [:err msg] or
  [:warn msg]: row-problems, then coverage-problems when the rows hold
  no error -- the compilation stops at its first problem, reported as an
  error, so run it once the rows are clean."
  [c]
  (let [curated   (read-curated c)
        excluded  (read-excluded c)
        anomalies (for [[file path] [["curated.csv" (curated-file c)] ["excluded.csv" (excluded-file c)]]
                        [tag x] (file-anomalies path)]
                    [file tag x])
        problems  (vec (row-problems curated excluded anomalies))]
    (if (some #(= :err (first %)) problems)
      problems
      (into problems
            (try
              (let [confirmed  (confirmed-country c)
                    ;; first registry wins, as in compile-confirmed
                    registered (index-first (for [r (registries c), [d level] (read-registered c r)]
                                              [d [r level]]))]
                (vec (coverage-problems curated excluded confirmed registered
                                        #(fs/exists? (harvest-file c %))
                                        (set (keys (get (mixed-roots) c))))))
              (catch clojure.lang.ExceptionInfo e
                [[:err (ex-message e)]]))))))

(defn cmd-check
  "Compile the decision files of the given countries (all by default),
  reporting every problem at once with its fix (row-problems,
  coverage-problems): exit 1 on an ERR, not on a WARN."
  [args]
  (if-let [countries (scoped-countries args)]
    (let [problems (for [c countries, [severity msg] (country-problems c)] [severity c msg])]
      (doseq [[severity c msg] problems]
        (err (if (= :err severity) "ERR: " "WARN: ") c ": " msg))
      (if (some #(= :err (first %)) problems)
        1
        (println (str "Decision files of " (count countries)
                      (if (next countries) " countries" " country") " compile"))))
    1))

;; ===========================================================================
;;  Dispatcher
;; ===========================================================================

(defn- exit-code
  "1 when one of the steps' results is 1, 0 otherwise."
  [& results]
  (if (some #{1} results) 1 0))

;; The four phases. Each chains its targeted commands in dependency
;; order and writes nothing of its own; `all` chains the phases the same
;; way (build reads enrich's country metadata, report reads build's
;; consolidated file).

(defn- run-collect
  "The harvest: fetch (+ retry on failure), normalize, probe, mx, then
  probe-roots on a full run (args are harvest roots, probe-roots is
  country-scoped)."
  [args]
  (exit-code
   (when-let [fails (seq (for [[f outcome] (fetch-all! args) :when (= :fail outcome)]
                           (harvest-root f)))]
     (cmd-retry (vec fails)))
   (cmd-normalize nil)
   (cmd-probe args)
   (cmd-mx args)
   (when (empty? args) (cmd-probe-roots []))))

(defn- run-build
  "The consolidated files: aggregate, domains."
  [_]
  (exit-code (cmd-aggregate nil) (cmd-domains nil)))

(defn- run-report
  "The curation files: propose (which writes to_curate.csv too), summary."
  [args]
  (exit-code (cmd-propose args) (cmd-summary args)))

(defn- run-all
  "The four phases in sequence. No argument: collect would take harvest
  roots, enrich and report country_dirs."
  [args]
  (if (seq args)
    (do (err "ERR: all takes no argument; run collect, enrich, build or report apart to narrow one") 1)
    (exit-code (run-collect []) (enrich/cmd-enrich []) (run-build []) (run-report []))))

(def commands
  "{sub-command handler}; a handler's integer result is the exit code."
  {"collect"     run-collect
   "enrich"      enrich/cmd-enrich
   "build"       run-build
   "report"      run-report
   "all"         run-all
   ;; collect
   "fetch"       cmd-fetch
   "retry"       cmd-retry
   "normalize"   cmd-normalize
   "probe"       cmd-probe
   "mx"          cmd-mx
   "probe-roots" cmd-probe-roots
   ;; enrich
   "build-qid"   enrich/cmd-build-qid
   "build-gec"   enrich/cmd-build-gec
   "build-un-ids" enrich/cmd-build-un-ids
   "subdivisions" enrich/cmd-subdivisions
   "wikidata"    enrich/cmd-wikidata
   "academia"    enrich/cmd-academia
   "ror"         enrich/cmd-ror
   "sopc"        enrich/cmd-sopc
   "iana"        enrich/cmd-iana
   "cia"         enrich/cmd-cia
   "un-desa"     enrich/cmd-un-desa
   ;; build
   "aggregate"   cmd-aggregate
   "domains"     cmd-domains
   ;; report
   "propose"     cmd-propose
   "todo"        cmd-todo
   "summary"     cmd-summary
   ;; other
   "probe-proposed" cmd-probe-proposed
   "wayback"     cmd-wayback
   "check"       cmd-check
   "govuk"       registries/cmd-govuk
   "indegree"    indegree/cmd-indegree})

(defn usage []
  (println "Usage: bb pipeline <command> [args…] (see scripts/README.org)

Phases (each chains the targeted commands below it):
  collect | enrich | build | report | all

Targeted commands:
  collect: fetch | retry | normalize | probe | mx | probe-roots
  enrich:  build-qid | build-gec | build-un-ids | subdivisions
           wikidata | academia | ror | sopc | iana | cia | un-desa
  build:   aggregate | domains
  report:  propose | todo | summary
  other:   probe-proposed | wayback | check | govuk | indegree

Environment variables: FORCE=1, MAX_AGE=days, PARALLEL=N, TIMEOUT=Ns"))

;; Run only as a script (bb scripts/pipeline.clj …), not when required
;; from another namespace or loaded in a REPL.
(when (= *file* (System/getProperty "babashka.file"))
  (dispatch commands usage *command-line-args*))
