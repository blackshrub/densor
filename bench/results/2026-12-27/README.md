# 27 December 2026

Densor (`d741438` with encryption added, published as `cce8a55`) against nine other servers, four rounds of `race.sh`.
Raw data: [race.tsv](race.tsv).

Read the numbers with care: **other work ran on the same machine.** Its load average was between 40 and 970 while the
race went on, and the cores of the race were shared with that work. The medians compare the servers with each other.
They are not what the machine can do when it is quiet, and the slowest requests (p99, p99.9) say more about the
neighbours than about the servers. The race will be repeated on a machine without other work.

| | |
|---|---|
| Machine | virtual machine (KVM), Intel Xeon Gold 6138 2.0 GHz, 64 virtual cores, 188 GB of memory |
| System | Debian 12, Linux 6.12 |
| Server | 8 threads on cores 32 to 39 |
| Load | 16 threads with 16 connections each, on cores 40 to 55 of the same machine |
| Data | 1 million keys of 16 bytes, values of 100 random bytes, 1 of 10 requests writes unless the test says otherwise |
| Time | 1.5 seconds for each test, 1 second for the two with memtier_benchmark |
| Persistence | off, for all of them (Kvrocks always writes to disk) |

| Server | Version |
|---|---|
| Densor | cce8a55 |
| Redis | 8.12.2 |
| Valkey | 9.2.2 |
| Redict | 7.3.6 |
| KeyDB | 6.3.4 |
| Dragonfly | 2.2.1 |
| Garnet | 2.2.15 |
| memcached | 1.6.47 |
| Pogocache | 1.3.2 |
| Kvrocks | 2.17.0 |

`cores` is what the server used of the processor, `us each` the processor time for one request, `n` the number of rounds.
The tests are described at the top of `race.sh`.

```
p1
  server       requests/s        best   p50 ms   p99 ms  p99.9 ms  cores  us each   n
  pogocache       726,126     748,027    0.286    2.253     6.029    6.9     9.53   4
  densor          725,745     808,042    0.246    4.260     5.832    7.3    10.02   4
  memcached       373,117     415,745    0.479    4.849     9.175    6.2    16.72   4
  dragonfly       370,138     405,646    0.631    1.982     5.046    7.5    20.16   4
  valkey          365,766     455,529    0.639    1.638     3.638    7.4    20.18   4
  garnet          258,914     289,082    0.909    3.702     6.226    6.3    24.52   4
  redis           243,950     448,561    0.880    4.604     7.438    4.5    18.63   4
  redict          175,431     207,278    1.229    7.930    14.024    7.5    42.53   4
  keydb           117,854     323,021    1.740   18.023    28.312    5.0    42.74   4
  kvrocks          96,194     172,974    1.942   14.418    24.117    4.5    46.28   4

p16
  server       requests/s        best   p50 ms   p99 ms  p99.9 ms  cores  us each   n
  densor        6,455,730   7,327,098    0.551    2.990     5.505    7.6     1.17   4
  pogocache     4,374,194   4,773,836    0.827    3.785     7.569    7.3     1.67   4
  garnet        2,443,532   2,529,158    1.524    4.653     8.421    6.3     2.56   4
  memcached     2,401,476   2,922,216    1.360    8.028    11.403    6.2     2.60   4
  dragonfly     1,141,050   1,478,103    3.048   11.403    16.188    6.1     5.38   4
  redis           743,448   1,158,369    5.439   12.321    17.498    2.9     3.85   4
  valkey          489,149     731,819    8.421   12.452    15.598    7.9    16.25   4
  redict          486,090     571,535    7.209   22.282   132.907    7.5    15.52   4
  keydb           371,392     543,309   11.174   26.608    33.685    2.6     6.89   4
  kvrocks         332,440     518,714    8.945   51.380    70.517    4.9    14.72   4

p16w
  server       requests/s        best   p50 ms   p99 ms  p99.9 ms  cores  us each   n
  densor        5,354,411   6,507,223    0.631    4.915     6.816    6.9     1.30   4
  pogocache     3,428,680   4,227,895    1.011    5.308     9.405    7.1     2.06   4
  garnet        2,517,758   2,873,588    1.425    4.309     7.340    5.8     2.32   4
  dragonfly     1,002,232   1,240,625    3.343   14.025    20.709    6.1     6.09   4
  redis           779,467   1,004,917    5.226   11.796    19.661    2.6     3.31   4
  memcached       649,778     691,757    5.899   13.631    19.137    6.3     9.76   4
  redict          463,032     485,221    7.864   23.331    31.851    7.6    16.34   4
  valkey          352,508     439,426   11.928   18.612    20.447    7.9    22.28   4
  keydb           269,446     356,316   14.352   44.564    58.720    2.4     9.05   4
  kvrocks          97,954     128,919   37.225  111.149   138.936    3.8    39.23   4

zipf
  server       requests/s        best   p50 ms   p99 ms  p99.9 ms  cores  us each   n
  densor        6,791,132   8,210,198    0.491    3.703     6.160    6.9     1.02   4
  pogocache     4,378,713   5,550,895    0.680    5.111    11.928    6.6     1.50   4
  garnet        2,927,085   3,215,293    1.262    4.178     7.537    5.9     2.00   4
  memcached     2,626,003   3,235,472    1.246    6.914    10.584    6.0     2.28   4
  dragonfly     1,179,952   1,328,600    2.982   10.649    14.877    6.5     5.50   4
  redis           826,868   1,155,384    4.768   12.059    16.450    2.7     3.32   4
  redict          665,765     716,498    5.636   12.321    17.039    7.5    11.21   4
  valkey          653,774     747,070    6.291    9.306    11.272    7.9    12.02   4
  keydb           385,192     563,551   10.716   27.132    32.637    2.5     6.62   4
  kvrocks         319,188     536,009   11.928   30.147    40.894    5.1    16.05   4

hot
  server       requests/s        best   p50 ms   p99 ms  p99.9 ms  cores  us each   n
  densor        8,358,056   9,406,865    0.402    4.391     5.571    6.6     0.79   4
  garnet        2,547,122   2,865,289    1.491    4.473     7.078    5.9     2.33   4
  memcached     1,261,307   1,383,900    3.113    7.078    10.748    6.4     5.08   4
  redis         1,153,703   1,525,472    3.375    8.487    12.190    3.0     2.62   4
  kvrocks       1,121,940   1,203,341    3.112    8.553    12.714    7.6     6.80   4
  pogocache     1,090,827   1,366,353    3.506    7.995    10.486    7.3     6.73   4
  dragonfly     1,068,486   1,181,519    3.604   13.500    18.088    3.8     3.56   4
  redict        1,034,262   1,134,654    3.670    9.568    11.404    7.6     7.37   4
  valkey          955,384   1,401,463    4.080    7.013     9.274    7.8     8.19   4
  keydb           666,536     916,322    5.571   21.168    28.967    3.2     4.81   4

hotw
  server       requests/s        best   p50 ms   p99 ms  p99.9 ms  cores  us each   n
  densor        3,163,154   3,317,939    1.212    3.752     6.816    6.9     2.19   4
  garnet        1,447,988   1,508,514    2.785    5.243     7.471    6.2     4.31   4
  redict        1,048,218   1,106,302    3.539    8.651    12.190    7.6     7.26   4
  dragonfly       824,327     946,764    4.522   13.894    18.350    3.3     3.98   4
  redis           817,236   1,323,559    4.277   11.404    14.418    2.7     3.25   4
  pogocache       624,378     769,803    5.899   12.976    18.874    7.5    12.08   4
  memcached       604,597     632,317    6.292   16.843    29.360    5.8     9.52   4
  valkey          534,423     837,939    7.864   10.224    11.665    7.6    14.24   4
  keydb           504,522     773,801    7.569   23.331    31.064    2.9     5.68   4
  kvrocks         101,735     111,747   37.225  115.343   153.092    1.4    13.87   4

rate
  server       requests/s        best   p50 ms   p99 ms  p99.9 ms  cores  us each   n
  valkey          100,016     100,067    0.076   15.237    23.397    6.7    66.85   4
  memcached       100,014     100,051    0.059   12.059    26.936    2.5    25.09   4
  pogocache       100,013     100,136    0.068    4.522     8.684    2.0    19.72   4
  densor          100,008     100,047    0.052    5.718    11.043    1.8    18.02   4
  garnet          100,001     100,214    0.051    8.749    24.117    4.0    39.77   4
  redis            99,968     100,062    0.799   24.117    33.424    2.9    28.92   4
  dragonfly        99,914     100,002    0.157    7.405    11.928    4.3    42.74   4
  redict           87,517     108,137  199.230  503.317   629.145    6.9    78.50   4
  kvrocks          78,505     102,467  275.776  746.586   813.695    3.8    48.10   4
  keydb            21,897      99,998  689.963 1325.400  1392.509    3.1   141.37   4

m1
  server       requests/s        best   p50 ms   p99 ms  p99.9 ms  cores  us each   n
  densor          518,770     665,945    0.335    4.143     8.047    2.9     5.52   4
  memcached       459,094     515,299    0.431    4.303     8.447    3.4     7.43   4
  pogocache       454,710     532,626    0.287    5.999    11.551    2.5     5.59   4
  valkey          346,863     446,999    0.579    4.559     8.575    7.0    20.18   4
  dragonfly       321,511     385,489    0.619    4.191     7.711    3.3    10.38   4
  redis           267,496     448,431    0.711    4.735     8.239    2.5     9.16   4
  garnet          262,846     277,319    0.731    4.463     7.455    2.6     9.91   4
  redict          210,518     235,798    1.167    3.479    12.831    3.7    17.75   4
  kvrocks         135,671     183,214    1.279   10.655    18.431    2.4    18.06   4
  keydb           132,451     315,937    0.599   18.687    28.799    2.4    18.49   4

m16
  server       requests/s        best   p50 ms   p99 ms  p99.9 ms  cores  us each   n
  densor        3,335,369   4,084,922    0.715    8.159    15.231    2.5     0.74   4
  garnet        2,860,101   3,440,289    1.059    6.079    12.351    2.6     0.91   4
  memcached     2,703,683   2,774,388    1.087    7.599    12.863    3.0     1.11   4
  pogocache     2,567,145   2,954,388    0.711   11.935    19.007    2.2     0.87   4
  redis         1,083,360   1,401,847    3.399    8.975    13.055    1.5     1.42   4
  dragonfly     1,025,341   1,280,790    3.127   14.655    21.823    2.8     2.72   4
  valkey          899,029   1,157,713    4.791   10.319    11.199    6.9     7.63   4
  redict          833,888     899,910    3.991   20.991    34.239    3.7     4.40   4
  keydb           427,637     602,555    9.311   32.639    58.111    1.5     3.45   4
  kvrocks         241,046     508,591   14.527   48.511    60.159    2.0     8.49   4
```

## What it says

- With 16 requests on their way on each connection, Densor answered 1.5 times as many as the next server (Pogocache),
  and 13 times as many as Valkey. With `memtier_benchmark` as the load it was 1.2 times as many as the next one (Garnet):
  there the load generator was the limit, Densor used 2.5 of its 8 cores.
- Without a pipeline it was level with Pogocache, and answered twice as many requests as Valkey, which had a lower p99.
- With one key for all requests it answered 3.3 times as many reads as the next server.
- At an even 100,000 requests per second Garnet, Densor and memcached were close to each other, and Densor used the
  least processor time.
