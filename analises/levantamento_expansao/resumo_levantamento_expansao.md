# Levantamento de Volume de Atendimentos — Expansão SISAB (`2013-04` a `2026-10`)

- Gerado em (UTC): `2026-12-08T18:24:53+00:00`
- Escopo consultado: **53 módulos (326 códigos CID)** — 6 atuais (benchmark) + 47 candidatos de expansão.
- Estratégia de coleta: `Unidade Geográfica = Brasil`, `Linha = Brasil`, `Coluna = CID`, 4 lotes de até 85 CIDs × 14 blocos de até 12 competências (56 consultas em 1077.5s).

## 1. Validação contra a camada Gold atual (6 módulos já coletados)

| Módulo | Total Levantado (12m/bloco) | CID Principal |
| :--- | :---: | :--- |
| `sifc` (Sifilis Congenita) | **117,828** | `A50` (64,127) |
| `sifg` (Sifilis em Gestante) | **86,406** | `O981` (86,406) |
| `toxc` (Toxoplasmose Congenita) | **31,299** | `P371` (31,299) |
| `src` (Sindrome da Rubeola Congenita) | **4,657** | `P350` (4,657) |
| `hepa` (Hepatites Virais) | **1,297** | `O984` (1,297) |
| `tetn` (Tetano Neonatal) | **167** | `A33` (167) |

## 2. Ranking Completo de Volume — Todos os 53 Módulos (Atuais + Expansão)

| # | Origem | Módulo | Morbidade | Total (`2013-04`..`2026-10`) | Recente (`~2022`..`2026`) | CIDs c/ dados | CID Principal |
| :---: | :---: | :--- | :--- | :---: | :---: | :---: | :--- |
| 1 | expansão | `grav_ar` | Supervisao de Gravidez de Alto Risco | **4,689,519** | 3,840,431 | 11/11 | `Z35` (2,725,767) |
| 2 | expansão | `rastr_pn` | Rastreamento Pre-Natal e Achados Anormais Antenatais | **2,155,389** | 1,235,745 | 18/18 | `Z36` (1,269,128) |
| 3 | expansão | `diabg` | Diabetes Mellitus na Gravidez | **837,161** | 729,323 | 7/7 | `O24` (298,325) |
| 4 | expansão | `hiptg` | Outros Transtornos Hipertensivos na Gravidez | **461,092** | 341,516 | 14/14 | `O13` (226,635) |
| 5 | expansão | `sdown` | Sindrome de Down | **407,170** | 306,645 | 5/5 | `Q90` (285,808) |
| 6 | expansão | `hipotc` | Hipotireoidismo Congenito e Deficiencia Congenita de Iodo | **317,679** | 198,175 | 7/7 | `E031` (208,959) |
| 7 | expansão | `itug` | Infeccoes do Trato Geniturinario na Gravidez | **306,181** | 201,201 | 8/8 | `O234` (212,744) |
| 8 | expansão | `abesp` | Aborto Espontaneo | **286,003** | 210,936 | 11/11 | `O03` (176,958) |
| 9 | expansão | `hemg` | Hemorragia do Inicio da Gravidez | **222,943** | 152,837 | 4/4 | `O200` (134,901) |
| 10 | expansão | `hiperg` | Hiperemese Gravidica e Vomitos Excessivos na Gravidez | **215,081** | 154,742 | 6/6 | `O210` (108,675) |
| 11 | expansão | `cardc` | Malformacoes Congenitas do Coracao | **190,809** | 149,630 | 46/46 | `Q211` (58,915) |
| 12 | expansão | `premat` | Prematuridade, Baixo Peso e Retardo de Crescimento Fetal | **168,625** | 133,982 | 10/10 | `P073` (71,258) |
| 13 | expansão | `ictern` | Ictericia Neonatal | **120,191** | 84,014 | 16/16 | `P599` (68,394) |
| 14 | **ATUAL** | `sifc` | Sifilis Congenita | **117,828** | 80,855 | 10/10 | `A50` (64,127) |
| 15 | expansão | `preecl` | Pre-Eclampsia e Eclampsia | **117,774** | 81,500 | 9/9 | `O149` (64,881) |
| 16 | expansão | `microc` | Microcefalia | **103,651** | 74,382 | 1/1 | `Q02` (103,651) |
| 17 | expansão | `mastp` | Infeccoes Mamarias Associadas ao Parto | **90,190** | 55,970 | 4/4 | `O912` (73,176) |
| 18 | **ATUAL** | `sifg` | Sifilis em Gestante | **86,406** | 64,147 | 1/1 | `O981` (86,406) |
| 19 | expansão | `anemg` | Anemia na Gravidez | **81,099** | 52,494 | 1/1 | `O990` (81,099) |
| 20 | expansão | `infpuer` | Infeccoes Puerperais | **70,350** | 41,036 | 8/8 | `O862` (27,614) |
| 21 | expansão | `infp` | Outras Infeccoes Especificas do Periodo Perinatal | **58,464** | 34,693 | 8/8 | `P390` (35,494) |
| 22 | expansão | `espbif` | Espinha Bifida | **57,049** | 41,614 | 11/11 | `Q05` (20,946) |
| 23 | expansão | `fendalp` | Fenda Labial e/ou Palatina | **48,820** | 32,765 | 19/19 | `Q35` (8,261) |
| 24 | expansão | `mentg` | Transtornos Mentais na Gravidez e Puerperio | **47,767** | 38,552 | 6/6 | `F53` (12,741) |
| 25 | **ATUAL** | `toxc` | Toxoplasmose Congenita | **31,299** | 23,403 | 1/1 | `P371` (31,299) |
| 26 | expansão | `tuboneur` | Anencefalia, Encefalocele e Hidrocefalia Congenita | **30,532** | 21,118 | 15/15 | `Q039` (9,648) |
| 27 | expansão | `doencg_outr` | Outras Doencas Maternas Complicando a Gravidez | **26,650** | 18,658 | 7/7 | `O998` (11,350) |
| 28 | expansão | `asfixn` | Hipoxia Intrauterina e Asfixia ao Nascer | **21,537** | 14,119 | 8/8 | `P21` (4,465) |
| 29 | expansão | `desng` | Desnutricao e Ganho de Peso Insuficiente na Gravidez | **17,577** | 9,653 | 2/2 | `O261` (11,142) |
| 30 | expansão | `protg` | Doencas por Protozoarios na Gestante | **11,908** | 11,061 | 1/1 | `O986` (11,908) |
| 31 | expansão | `candn` | Candidiase Neonatal | **11,513** | 6,623 | 1/1 | `P375` (11,513) |
| 32 | expansão | `herc` | Herpes Congenito | **10,042** | 7,484 | 1/1 | `P352` (10,042) |
| 33 | expansão | `onfn` | Onfalite do Recem-Nascido | **7,222** | 4,816 | 1/1 | `P38` (7,222) |
| 34 | **ATUAL** | `src` | Sindrome da Rubeola Congenita | **4,657** | 3,229 | 1/1 | `P350` (4,657) |
| 35 | expansão | `pnec` | Pneumonia Congenita | **4,429** | 2,213 | 10/10 | `P23` (2,693) |
| 36 | expansão | `cmvc` | Citomegalovirus Congenito | **3,173** | 2,279 | 1/1 | `P351` (3,173) |
| 37 | expansão | `gong` | Gonorreia na Gestante | **3,091** | 1,924 | 1/1 | `O982` (3,091) |
| 38 | expansão | `infg_outr` | Outras Doencas Infecciosas/Parasitarias na Gestante | **2,214** | 1,504 | 2/2 | `O989` (1,344) |
| 39 | expansão | `hemoln` | Doenca Hemolitica do Feto e do Recem-Nascido | **1,707** | 1,260 | 5/5 | `P550` (520) |
| 40 | expansão | `nocmat` | Exposicao Fetal/Neonatal a Tabaco, Alcool e Drogas Maternas | **1,375** | 1,104 | 4/4 | `P044` (727) |
| 41 | **ATUAL** | `hepa` | Hepatites Virais | **1,297** | 902 | 1/1 | `O984` (1,297) |
| 42 | expansão | `virc` | Outras Doencas Virais Congenitas | **1,206** | 700 | 2/2 | `P359` (936) |
| 43 | expansão | `infc_outr` | Outras Doencas Infecciosas e Parasitarias Congenitas | **1,161** | 794 | 2/2 | `P379` (990) |
| 44 | expansão | `sepn` | Septicemia Bacteriana do Recem-Nascido | **1,110** | 716 | 9/9 | `P36` (377) |
| 45 | expansão | `virg` | Outras Doencas Virais na Gestante | **1,110** | 849 | 1/1 | `O985` (1,110) |
| 46 | expansão | `istg` | Outras ISTs na Gestante | **785** | 507 | 1/1 | `O983` (785) |
| 47 | expansão | `teto` | Tetano Obstetrico | **751** | 240 | 1/1 | `A34` (751) |
| 48 | expansão | `tubg` | Tuberculose na Gestante | **738** | 526 | 1/1 | `O980` (738) |
| 49 | expansão | `tubc` | Tuberculose Congenita | **313** | 181 | 1/1 | `P370` (313) |
| 50 | expansão | `hepc` | Hepatite Viral Congenita | **192** | 110 | 1/1 | `P353` (192) |
| 51 | **ATUAL** | `tetn` | Tetano Neonatal | **167** | 53 | 1/1 | `A33` (167) |
| 52 | expansão | `malc` | Malaria Congenita | **152** | 64 | 2/2 | `P373` (101) |
| 53 | expansão | `listn` | Listeriose Neonatal | **10** | 2 | 1/1 | `P372` (10) |
