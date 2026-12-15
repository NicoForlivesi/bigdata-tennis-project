# Tennis – DAG e tempi dei due job su EMR

## 1. In breve

Il job legge 52,27M punti al servizio (`points.csv`, 5,7 GB), 361K match e 13K giocatori e produce due output:
**Season** (una riga per giocatore e anno) e **Profilo** (classificazione per superficie). Le due versioni restituiscono
gli stessi CSV, byte per byte.

| | Job 1 – non ottimizzato | Job 2 – ottimizzato |
|---|---|---|
| Punti | join con i match **prima** di aggregare | **pre-aggregati** per (match, giocatore al servizio) |
| Match e giocatori | `join` | **broadcast** (`collectAsMap`) |
| Join servizio–risultati | con shuffle | **co-partizionato**, senza shuffle |
| RDD season (usato da entrambi gli output) | non in cache | **in cache** |
| Partizioni | di default (86) | `num_partitions = 8` |
| Shuffle (sort escluso) | 11 | 8 |

Esecuzione su EMR: cluster con 1 master + 2 core `m4.large`. Spark ha usato **un solo executor da 4 core**, quindi gli
stage con 86 task girano a ondate di 4.

**Un job, due output.** Il job concordato è una sola pipeline: lettura → RDD season → due output. In Spark ogni `save` è
un'azione, quindi ogni versione lancia 2 job Spark (il job 2 ne aggiunge altri 2: i `collectAsMap` dei broadcast).
Non sono però due job indipendenti: l'Output 2 riparte dall'RDD season dell'Output 1. Nel job 1 riusa i file di shuffle
(stage skipped), nel job 2 legge la cache. Nei lab ogni job scriveva un solo output; qui i due output condividono la
pipeline, ed è questo che rende utile la cache. Anche preso da solo, ogni output ha più di 2 shuffle.

**History (run 1):** `history/eventlog_v2_run1-1exec_job1_application_1797276657658_0003_1` (job 1) e
`history/eventlog_v2_run1-1exec_job2_application_1797276657658_0004_1` (job 2); quelle della run 2 sono nella sezione 5. Si aprono nel
History Server locale (http://localhost:18080). Gli screenshot qui sotto vengono da lì: scheda *Jobs* → clic su un job →
*DAG Visualization*.

**Come si legge il DAG:**
- ogni riquadro rosso è uno **stage**; un nuovo stage inizia dove c'è uno **shuffle**;
- i riquadri grigi sono stage **skipped**: Spark riusa i file di shuffle già scritti e non li ricalcola;
- il **puntino verde** indica un RDD in **cache**.

---

## 2. Job 1 – non ottimizzato

![Job Spark del job 1](img/explanation/job1-jobs-table.png)

Il job 1 lancia due job Spark, uno per ogni `save`: Output 1 dura **7,1 min**, Output 2 **17 s**.

### Output 1 (Season) – job Spark 0

![DAG del job 1, Output 1](img/explanation/job1-dag-output1.png)

| Stage | Cosa fa | Dato chiave |
|---|---|---|
| 0 | match → `flatMap` (vittoria/sconfitta) → lato map del `reduceByKey` dei risultati | 1,3 MB |
| 1 | match → `map` (matchId → anno, superficie) → lato sinistro del join | 4,4 MB |
| **2** | **lettura dei 52M punti** → `map` → lato destro del join | **shuffle write 449,6 MB, 52,27M record; 156 s** |
| **3** | **`join` punti–match** → `map` → lato map del `reduceByKey` al servizio | **256 s**, legge 454 MB |
| 4 | `reduceByKey` dei risultati, ripartizionato per il join con il servizio | 2 task |
| 5 | `reduceByKey` al servizio + `join` servizio–risultati → `map` per (giocatore, anno) | 24,4 MB letti |
| 6 | giocatori → `map` → lato del join | 0,35 MB |
| 7 | `reduceByKey` (giocatore, anno) → `map` → lato del join con i giocatori | 46.362 righe |
| 8 | `join` giocatori → `coalesce(1)` | |
| 9 | `sortByKey` → scrittura del CSV | |

Il costo è tutto negli **stage 2 e 3**: 412 s su 429. I 52M punti vengono spostati uno per uno nello shuffle del join
(450 MB) e poi uniti ai match.

Gli stage 4 e 6 risultano lunghi (140 s e 156 s), ma lavorano pochissimo: 4,5 s e 0,7 s di tempo executor. Erano solo in
attesa che i 4 core si liberassero dalle ondate degli stage 2 e 3.

Gli stage piccoli (5, 7) girano con **86 task**, cioè le partizioni di default. Sono tante quante gli split di input del
file da 5,7 GB (64 MB l'uno), anche se qui i dati sono pochi MB.

Nota su Scala: nello stage 4 viene rimescolato solo l'RDD dei risultati. L'RDD al servizio esce già da un `reduceByKey`
con 86 partizioni, e il `join` riusa quel partitioner.

### Output 2 (Profilo) – job Spark 1

![DAG del job 1, Output 2](img/explanation/job1-dag-output2.png)

- **Stage 10–14 grigi (skipped)**: l'RDD season non è in cache, ma Spark **non ricalcola il join dei punti**. I file di
  shuffle scritti per l'Output 1 esistono ancora, perché è lo stesso RDD nello stesso programma, e vengono riusati.
- **Stage 15** rifà solo la parte "stretta" dopo l'ultimo shuffle: rilegge i file di shuffle (24,4 MB), rifà il join
  servizio–risultati e poi applica `filter` (Hard/Clay/Grass) e `map`. Costa 8,9 s.
- Stage 16–21: i 4 shuffle del profilo (`reduceByKey` per giocatore e superficie, `reduceByKey` per giocatore, `join`,
  `reduceByKey` della superficie migliore), il join con i giocatori (stage 18 → 20) e il sort. Sono tutti da pochi MB.

---

## 3. Job 2 – ottimizzato

![Job Spark del job 2](img/explanation/job2-jobs-table.png)

Il job 2 lancia quattro job Spark:
- i due `collectAsMap` che costruiscono i broadcast: match in 13 s, giocatori in 0,4 s;
- Output 1 in **2,4 min**;
- Output 2 in **3 s**.

### Output 1 (Season) – job Spark 2

![DAG del job 2, Output 1](img/explanation/job2-dag-output1.png)

| Stage | Cosa fa | Dato chiave |
|---|---|---|
| **2** | lettura dei 52M punti → `map` → lato map del `reduceByKey` per (match, giocatore al servizio) | **shuffle write 24,0 MB, 722K record; 122 s** |
| **3** | `reduceByKey` (pre-aggregazione) → `map` con **broadcast** dei match → `filter` → `map` | **8 task, 10 s** |
| 4 | match → `flatMap` → lato map del `reduceByKey` dei risultati (in parallelo allo stage 2) | 1,3 MB |
| **5** | **due `reduceByKey` + `join` nello stesso stage** → `map` (**cache**, puntino verde) → `map` | 3,4 s |
| 6 | `reduceByKey` (giocatore, anno) → `map` con **broadcast** dei giocatori → `filter` → `coalesce(1)` | |
| 7 | `sortByKey` → scrittura del CSV | |

Dove si vede ogni ottimizzazione:
Il job 2 applica tre ottimizzazioni: aggrega prima del join (pre-aggregazione), sostituisce i join con il broadcast, e aggiunge partizioni, join co-partizionato e cache.
- **Pre-aggregazione (stage 2 → 3):** il `reduceByKey` combina i punti già sul lato map, quindi nello shuffle passano
  722K record (24 MB) invece di 52M (450 MB). È **18,7 volte meno**. Lo stage successivo scende da 256 s a 10 s.
- **Broadcast:** nel DAG non ci sono stage che leggono `textFile` dei match o dei giocatori per fare un join. Al loro posto
  ci sono due piccoli job `collectAsMap` (13,7 s in tutto), poi un `map` che cerca il valore nella mappa broadcast.
- **Join co-partizionato (stage 5):** le due frecce dei `reduceByKey` entrano nel `join` **dentro lo stesso stage**. Il join
  non crea un nuovo stage, quindi nessuno shuffle. Entrambi i lati escono da `reduceByKey(..., num_partitions)`, quindi
  hanno lo stesso partitioner. Nel job 1 serviva lo stage 4 in più.
- **Cache (stage 5, puntino verde):** l'RDD season viene salvato in memoria mentre si calcola l'Output 1.
- **`num_partitions = 8`:** gli stage dopo la lettura hanno 8 task invece di 86.

### Output 2 (Profilo) – job Spark 3

![DAG del job 2, Output 2](img/explanation/job2-dag-output2.png)

- Stage 8–10 grigi (skipped), come nel job 1.
- **Stage 11** parte dal puntino verde: legge l'RDD season **dalla cache**, con 16,7 MB di input, 82.107 record e
  0 byte di shuffle letti. Il join servizio–risultati non viene rifatto: 0,4 s contro gli 8,9 s dello stage 15 del job 1.
- Stage 12–16: gli stessi 4 shuffle del profilo, con 8 task ciascuno. Il join con i giocatori è sostituito dal broadcast
  (stage 15), quindi manca lo stage che nel job 1 leggeva `players.csv`.

La cache qui fa guadagnare **poco** (circa 8 s), perché anche senza cache il job 1 riusa i file di shuffle e salta il
lavoro pesante. Il grosso del guadagno viene da pre-aggregazione e broadcast.

---

## 4. Confronto dei tempi

| | Job 1 | Job 2 | |
|---|---|---|---|
| **Durata dell'applicazione** | **459 s** | **173 s** | **2,6× più veloce** |
| `collectAsMap` (broadcast) | – | 13,7 s | |
| Output 1 (job Spark) | 7,1 min (429 s) | 2,4 min (141 s) | 3,0× |
| Output 2 (job Spark) | 17 s | 3 s | |
| Shuffle write totale | 500,7 MB | 44,8 MB | 11× meno |
| Shuffle dei punti | 449,6 MB (52M record) | 24,0 MB (722K record) | 18,7× meno |
| Stage eseguiti / saltati | 17 / 5 | 14 / 3 | |
| Task | 702 | 144 | |
| Input letto | 5,8 GB | 5,8 GB + 16,7 MB dalla cache | uguale |

Timeline del job 1: il job Spark 0 (Output 1) occupa quasi tutta l'applicazione.

![Timeline del job 1](img/explanation/job1-timeline.png)

Timeline del job 2: prima i due `collectAsMap`, poi l'Output 1 molto più corto.

![Timeline del job 2](img/explanation/job2-timeline.png)

**Da dove viene il 2,6×:**
- Entrambi i job leggono gli stessi 5,7 GB da S3: è la parte fissa, circa 120-150 s.
- Il job 1 aggiunge lo shuffle dei 52M punti e il join (stage 3, 256 s). Il job 2 lo sostituisce con la pre-aggregazione
  (stage 3, 10 s): da solo questo vale quasi tutta la differenza.
- Il resto arriva da meno stage e meno task (broadcast, join senza shuffle, 8 partizioni) e dalla cache nell'Output 2.
- Il guadagno è limitato dalla lettura del file, che è uguale per i due job. Inoltre si è usato un solo executor da
  4 core: con più executor la lettura si dividerebbe tra più nodi.

---

## 5. Più executor: shuffle in rete

### Run 1: un solo executor, shuffle senza rete

**Configurazione.** Cluster e `spark-submit` sono quelli di default del lab (`docs/deploying-spark.md`): 1 master + 2 core
`m4.large`, `--deploy-mode cluster`, nessuna opzione sulle risorse. Nella scheda *Environment* della history si vedono
i default EMR: `spark.executor.memory = 4269M`, `spark.executor.cores = 4`, `spark.dynamicAllocation.enabled = true`.

**Perché un solo executor.** In `cluster` mode il driver gira su uno dei due core node (2 GB + overhead ≈ 2,4 GB). Un
m4.large ha 8 GB, YARN ne offre circa 6, e un executor chiede 4269 MB + 10% di overhead ≈ 4,7 GB: sul nodo del driver
non ci sta, sull'altro ne entra uno solo. Quindi **1 executor da 4 core**, su un nodo che ha solo 2 vCPU.

**Conseguenza.** Ogni task legge i blocchi di shuffle dello stage precedente: in locale se sono sullo stesso nodo, in
rete se sono su altri nodi. Con un solo executor è tutto locale: shuffle read remoto **0 MB** in entrambi i job.

### Run 2: 4 executor, configurati con le formule del lab 104

Le formule del lab 104 non si applicano agli m4.large: con 2 core, executor per nodo = ⌊(2 − 1) / 3⌋ = 0. Si è usato
quindi il nodo dell'"Example 2" delle slide (4 core, 16 GB), cioè `m4.xlarge`. L'esempio usa 9 nodi, ma il Learner Lab
ha rifiutato 9 core node (il cluster è stato terminato in fase di provisioning), quindi i core node sono **5**.

| Parametro | Formula | Valore |
|---|---|---|
| `--executor-cores` | 3-5, usando (4 − 1) core per nodo (1 per i daemon) | 3 |
| executor per nodo | ⌊(4 − 1) / 3⌋ | 1 |
| `--num-executors` | 5 nodi × 1 − 1 (un posto per l'AM, che in cluster mode contiene il driver) | 4 |
| `--executor-memory` | 16 × 0,75 × (1 − 0,1) / 1 = 10,8 GB → 10g (11g + overhead supera i 12 GB per container di YARN) | 10g |
| `--driver-memory` / `--driver-cores` | | 2g / 1 |
| `spark.dynamicAllocation.enabled` | altrimenti `--num-executors` è solo il valore iniziale | false |

Nel job 2 `num_partitions` passa da 8 a **24** = 2 × 12 core degli executor (stessa regola: 2 task per core). Il codice
è lo stesso; gli output sono identici, byte per byte, tra job 1 e job 2 e rispetto alla run 1.

**History (run 2):** `history/eventlog_v2_run2-4exec_job1_application_1797332667320_0005_1` (job 1) e
`history/eventlog_v2_run2-4exec_job2_application_1797332667320_0006_1` (job 2). Nella scheda
*Executors* ci sono 4 executor da 3 core su 4 host diversi.

| | Job 1, run 1 | Job 1, run 2 | Job 2, run 1 | Job 2, run 2 |
|---|---|---|---|---|
| Executor | 1 × 4 core | 4 × 3 core | 1 × 4 core | 4 × 3 core |
| **Durata dell'applicazione** | 459 s | **84 s** | 173 s | **53 s** |
| Output 1 (job Spark) | 429 s | 69 s | 141 s | 27 s |
| Shuffle write | 500,7 MB | 500,7 MB | 44,8 MB | 51,7 MB |
| Shuffle read **remoto** | 0 MB | **392,6 MB (74%)** | 0 MB | **36,2 MB (69%)** |
| Fetch wait (somma sui task) | 0,2 s | 3,8 s | 0 s | 1,0 s |
| Job 1 / job 2 | 2,6× | | | |
| Job 1 / job 2, run 2 | | 1,6× | | |

**Lo shuffle passa in rete.** Con k = 4 nodi circa (k − 1)/k = 3/4 dei byte di shuffle arrivano da altri nodi: 74% nel
job 1, 69% nel job 2 (colonna *Remote Bytes Read* nella scheda *Stages*). Il job 2 scrive un po' più di shuffle (51,7
contro 44,8 MB) perché ha 24 partizioni invece di 8.

**L'overhead della rete è piccolo.** Il *fetch wait time* (tempo in cui i task aspettano i blocchi di shuffle) sale da
0,2 a 3,8 s nel job 1, ma è sommato su tutti i task. Nello stage del join dei punti (stage 4 della run 2: 454 MB letti,
341 MB in rete) i task lavorano 394 s, di cui 372 s di CPU e solo 0,6 s di fetch wait. Lo shuffle costa soprattutto
serializzare, ordinare, scrivere e rileggere 52M record, non trasferirli: m4.xlarge ha una rete veloce rispetto a
questi volumi.

**Perché la run 2 è così più veloce.** Non solo per i 12 core contro 4. Nella run 1 lo stesso stage del join impiegava
1.011 s di task con solo 439 s di CPU e 89 s di GC: 4 task contemporanei su un nodo con 2 vCPU, quindi i task aspettavano
la CPU. Nella run 2 (3 core su 4 vCPU, uno lasciato ai daemon) la CPU è il 94% del tempo dei task e il GC scende a 10 s.
È l'effetto delle regole del lab 104.

**Il vantaggio del job 2 scende da 2,6× a 1,6×.** Il lavoro in più del job 1 (shuffle e join di 52M record) si divide
bene su 12 core. Nel job 2 pesa di più la parte fissa: lettura dei 5,7 GB da S3 (~18 s), i due `collectAsMap` sul driver
(12 s), l'avvio. Più risorse riducono il distacco, ma l'ottimizzazione resta: ~10× meno shuffle, 18,7× meno shuffle dei
punti, 84 s contro 53 s.

**Limiti del confronto tra run 1 e run 2.** Cambiano insieme tipo di nodo, numero di core ed executor (e, nel job 2, le
partizioni): la differenza di tempo non misura solo la rete. L'effetto della rete si legge nello shuffle read remoto e
nel fetch wait. Il confronto tra job 1 e job 2 resta corretto dentro ciascuna run, perché le due versioni girano nelle
stesse condizioni.
