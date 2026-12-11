# Catálogo de Expansão de Morbidades CID-10 — SISAB

Levantamento de morbidades candidatas para expandir o conjunto atual de 6 agravos (`sifg`, `hepa`, `sifc`, `src`, `tetn`, `toxc`), seguindo estritamente o critério epidemiológico do projeto: **códigos CID-10 que carregam inerentemente o caráter congênito, neonatal/perinatal, pré-natal ou de complicação da gravidez/parto/puerpério**.

## Fontes cruzadas e critérios técnicos

1. **Tabela oficial de categorias:** `referencias/CID-10-CATEGORIAS.CSV` (2.045 categorias).
2. **Tabela oficial de subcategorias:** `referencias/CID-10-SUBCATEGORIAS.CSV` (12.451 subcategorias).
3. **Lista de Tabulação para Morbidade CID-10 (DATASUS/SIH):** `https://tabnet.datasus.gov.br/cgi/sih/mxcid10lm.htm`.
4. **Regra do SISAB (árvore CID):** no portal do SISAB, marcar um código pai (3 caracteres) não marca os filhos (4 caracteres). Portanto:
   - Quando a **categoria inteira** pertence ao escopo (ex.: `O24` Diabetes na gravidez, `P36` Sepse neonatal, `Q05` Espinha bífida), o catálogo lista o código pai + todas as subcategorias existentes na tabela DATASUS.
   - Quando **apenas subcategorias específicas** pertencem ao escopo (ex.: `O980`, `P351`, `E030`/`E031` sem o pai `E03` que mistura hipotireoidismo adquirido), listam-se estritamente essas subcategorias.
5. **Achado importante na tabela DATASUS (`O987` ausente):** a subcategoria `O987` (*HIV complicando a gravidez*), adicionada em revisões posteriores da OMS, **não existe** em `CID-10-SUBCATEGORIAS.CSV` do DATASUS (`O98` pula de `O986` para `O988`). No SISAB, esses casos tendem a aparecer em `O985` (*Outras doenças virais na gravidez*), `O988` ou sob códigos gerais não específicos de gestação (`B20`–`B24`, `Z21`), que foram mantidos fora deste catálogo por não terem marcação inerente de gravidez/congênito.
6. **Zero sobreposição:** nenhum dos 15 códigos já coletados em `config/catalogos/morbidades_cid.json` (`A33`, `A50`/`A500`–`A509`, `O981`, `O984`, `P350`, `P371`) foi repetido aqui.

## Como usar o catálogo de expansão

O arquivo pronto está em `config/catalogo_expansao_morbidades.json` (fora de `config/catalogos/` para não disparar 47 extrações automáticas em `main.py --modulo todos`).

```bash
# listar os modulos disponiveis no catalogo de expansao
python main.py --catalogo config/catalogo_expansao_morbidades.json --listar-modulos

# testar 3 competencias de um modulo candidato (ex.: diabetes na gravidez)
python main.py --catalogo config/catalogo_expansao_morbidades.json --modulo diabg --limite 3 --headed

# quando aprovar um modulo para producao, copie a entrada dele para config/catalogos/morbidades_cid.json
# (ou crie um novo arquivo JSON dedicado dentro de config/catalogos/)
```

---

## Bloco 1 - Infecciosas complicando a gravidez, parto e puerperio (espelho de sifg/hepa)

| Módulo | Morbidade | Grupo DATASUS (`mxcid10lm`) | Qtd. CIDs | Códigos CID-10 | Justificativa / Escopo |
| :--- | :--- | :--- | :---: | :--- | :--- |
| `tubg` | Tuberculose na Gestante | Cap. XV \| Lista Morb. 244 (O85-O99) | 1 | `O980` | Tuberculose complicando a gravidez, parto e puerperio (par materno de tubc). |
| `gong` | Gonorreia na Gestante | Cap. XV \| Lista Morb. 244 (O85-O99) | 1 | `O982` | Infeccao gonococica complicando a gravidez, parto e puerperio. |
| `istg` | Outras ISTs na Gestante | Cap. XV \| Lista Morb. 244 (O85-O99) | 1 | `O983` | Outras infeccoes de transmissao predominantemente sexual (clamidia, tricomoniase etc.) na gravidez. |
| `virg` | Outras Doencas Virais na Gestante | Cap. XV \| Lista Morb. 244 (O85-O99) | 1 | `O985` | Outras doencas virais complicando a gravidez (ex.: herpes, arboviroses/Zika, HIV quando codificado em O98.5). |
| `protg` | Doencas por Protozoarios na Gestante | Cap. XV \| Lista Morb. 244 (O85-O99) | 1 | `O986` | Protozooses complicando a gravidez (toxoplasmose, malaria e Chagas maternas; par materno de toxc/malc). |
| `infg_outr` | Outras Doencas Infecciosas/Parasitarias na Gestante | Cap. XV \| Lista Morb. 244 (O85-O99) | 2 | `O988`, `O989` | Outras doencas infecciosas e parasitarias maternas (e NE) complicando a gravidez. |
| `teto` | Tetano Obstetrico | Cap. I \| Lista Morb. 013 (A34-A35) | 1 | `A34` | Tetano obstetrico (par materno direto de tetn A33). |

## Bloco 2 - Infecciosas congenitas e especificas do periodo perinatal (espelho de src/toxc/sifc)

| Módulo | Morbidade | Grupo DATASUS (`mxcid10lm`) | Qtd. CIDs | Códigos CID-10 | Justificativa / Escopo |
| :--- | :--- | :--- | :---: | :--- | :--- |
| `cmvc` | Citomegalovirus Congenito | Cap. XVI \| Lista Morb. 250 (P35-P37) | 1 | `P351` | Infeccao congenita por citomegalovirus (grupo TORCH). |
| `herc` | Herpes Congenito | Cap. XVI \| Lista Morb. 250 (P35-P37) | 1 | `P352` | Infeccao congenita por virus do herpes simples (grupo TORCH). |
| `hepc` | Hepatite Viral Congenita | Cap. XVI \| Lista Morb. 250 (P35-P37) | 1 | `P353` | Hepatite viral congenita (par congenito direto de hepa O984). |
| `virc` | Outras Doencas Virais Congenitas | Cap. XVI \| Lista Morb. 250 (P35-P37) | 2 | `P358`, `P359` | Outras doencas virais congenitas (e NE), incluindo casos de sindrome congenita do Zika. |
| `tubc` | Tuberculose Congenita | Cap. XVI \| Lista Morb. 250 (P35-P37) | 1 | `P370` | Tuberculose congenita (par congenito direto de tubg O980). |
| `listn` | Listeriose Neonatal | Cap. XVI \| Lista Morb. 250 (P35-P37) | 1 | `P372` | Listeriose neonatal disseminada. |
| `malc` | Malaria Congenita | Cap. XVI \| Lista Morb. 250 (P35-P37) | 2 | `P373`, `P374` | Malaria falciparum congenita e outras malarias congenitas. |
| `candn` | Candidiase Neonatal | Cap. XVI \| Lista Morb. 250 (P35-P37) | 1 | `P375` | Candidiase neonatal. |
| `infc_outr` | Outras Doencas Infecciosas e Parasitarias Congenitas | Cap. XVI \| Lista Morb. 250 (P35-P37) | 2 | `P378`, `P379` | Outras doencas infecciosas e parasitarias congenitas especificadas e NE. |
| `sepn` | Septicemia Bacteriana do Recem-Nascido | Cap. XVI \| Lista Morb. 250 (P35-P37) | 9 | `P36`, `P360`, `P361`, `P362`, ... (`P369`) | Sepse bacteriana neonatal (estreptococo B, estafilococo, E. coli, anaerobios e NE). |
| `onfn` | Onfalite do Recem-Nascido | Cap. XVI \| Lista Morb. 251 (P38-P39) | 1 | `P38` | Onfalite do recem-nascido com ou sem hemorragia leve. |
| `infp` | Outras Infeccoes Especificas do Periodo Perinatal | Cap. XVI \| Lista Morb. 251 (P38-P39) | 8 | `P39`, `P390`, `P391`, `P392`, ... (`P399`) | Mastite, conjuntivite, ITU, infeccao de pele neonatais e infeccao intra-amniotica. |
| `pnec` | Pneumonia Congenita | Cap. XVI \| Lista Morb. 249 (P22-P28) | 10 | `P23`, `P230`, `P231`, `P232`, ... (`P239`) | Pneumonia congenita (viral, clamidia, estreptococo B, E. coli, outras e NE). |

## Bloco 3 - Morbidades clinicas e obstetricas na gravidez e puerperio (pre-natal e alto risco)

| Módulo | Morbidade | Grupo DATASUS (`mxcid10lm`) | Qtd. CIDs | Códigos CID-10 | Justificativa / Escopo |
| :--- | :--- | :--- | :---: | :--- | :--- |
| `preecl` | Pre-Eclampsia e Eclampsia | Cap. XV \| Lista Morb. 237 (O10-O16) | 9 | `O14`, `O140`, `O141`, `O149`, ... (`O159`) | Hipertensao gestacional com proteinuria significativa (pre-eclampsia) e eclampsia. |
| `hiptg` | Outros Transtornos Hipertensivos na Gravidez | Cap. XV \| Lista Morb. 237 (O10-O16) | 14 | `O10`, `O100`, `O101`, `O102`, ... (`O16`) | Hipertensao pre-existente, edema/proteinuria gestacionais e hipertensao gestacional sem proteinuria. |
| `diabg` | Diabetes Mellitus na Gravidez | Cap. XV \| Lista Morb. 242 (O20-O29...) | 7 | `O24`, `O240`, `O241`, `O242`, ... (`O249`) | Diabetes mellitus pre-existente complicando a gravidez e diabetes gestacional (O244). |
| `itug` | Infeccoes do Trato Geniturinario na Gravidez | Cap. XV \| Lista Morb. 242 (O20-O29...) | 8 | `O23`, `O230`, `O231`, `O232`, ... (`O239`) | Infeccoes renais, vesicais, uretrais, urinarias e genitais na gravidez. |
| `anemg` | Anemia na Gravidez | Cap. XV \| Lista Morb. 244 (O85-O99) | 1 | `O990` | Anemia complicando a gravidez, o parto e o puerperio. |
| `desng` | Desnutricao e Ganho de Peso Insuficiente na Gravidez | Cap. XV \| Lista Morb. 242 (O20-O29...) | 2 | `O25`, `O261` | Desnutricao na gravidez e ganho de peso insuficiente. |
| `hemg` | Hemorragia do Inicio da Gravidez | Cap. XV \| Lista Morb. 242 (O20-O29...) | 4 | `O20`, `O200`, `O208`, `O209` | Ameaca de aborto e outras hemorragias do inicio da gravidez. |
| `hiperg` | Hiperemese Gravidica e Vomitos Excessivos na Gravidez | Cap. XV \| Lista Morb. 242 (O20-O29...) | 6 | `O21`, `O210`, `O211`, `O212`, `O218`, `O219` | Hiperemese gravidica (leve e com disturbio metabolico) e vomitos tardios/complicando a gravidez. |
| `abesp` | Aborto Espontaneo | Cap. XV \| Lista Morb. 234 (O03) | 11 | `O03`, `O030`, `O031`, `O032`, ... (`O039`) | Aborto espontaneo (incompleto, completo, com ou sem complicacoes). |
| `infpuer` | Infeccoes Puerperais | Cap. XV \| Lista Morb. 244 (O85-O99) | 8 | `O85`, `O86`, `O860`, `O861`, ... (`O868`) | Infeccao puerperal, infeccao de incisao cirurgica obstetrica e infeccoes genitourinarias pos-parto. |
| `mastp` | Infeccoes Mamarias Associadas ao Parto | Cap. XV \| Lista Morb. 244 (O85-O99) | 4 | `O91`, `O910`, `O911`, `O912` | Infeccao do mamilo, abscesso da mama e mastite nao purulenta associadas ao parto. |
| `mentg` | Transtornos Mentais na Gravidez e Puerperio | Cap. XV (244) + Cap. V (112-119) | 6 | `O993`, `F53`, `F530`, `F531`, `F538`, `F539` | Transtornos mentais e do SNC complicando a gravidez e transtornos mentais associados ao puerperio. |
| `doencg_outr` | Outras Doencas Maternas Complicando a Gravidez | Cap. XV \| Lista Morb. 244 (O85-O99) | 7 | `O991`, `O992`, `O994`, `O995`, ... (`O998`) | Doencas hematologicas/imunes, endocrinas, circulatorias, respiratorias, digestivas e de pele na gravidez. |

## Bloco 4 - Afeccoes perinatais/neonatais nao-infecciosas e triagem congenita

| Módulo | Morbidade | Grupo DATASUS (`mxcid10lm`) | Qtd. CIDs | Códigos CID-10 | Justificativa / Escopo |
| :--- | :--- | :--- | :---: | :--- | :--- |
| `premat` | Prematuridade, Baixo Peso e Retardo de Crescimento Fetal | Cap. XVI \| Lista Morb. 246 (P05-P07) | 10 | `P05`, `P050`, `P051`, `P052`, ... (`P073`) | Crescimento fetal retardado, desnutricao fetal, gestacao de curta duracao e baixo peso ao nascer. |
| `asfixn` | Hipoxia Intrauterina e Asfixia ao Nascer | Cap. XVI \| Lista Morb. 248 (P20-P21) | 8 | `P20`, `P200`, `P201`, `P209`, ... (`P219`) | Hipoxia intrauterina e asfixia leve, moderada ou grave ao nascer. |
| `hemoln` | Doenca Hemolitica do Feto e do Recem-Nascido | Cap. XVI \| Lista Morb. 252 (P55) | 5 | `P55`, `P550`, `P551`, `P558`, `P559` | Isoimunizacao Rh, ABO e outras doencas hemoliticas do feto e RN. |
| `ictern` | Ictericia Neonatal | Cap. XVI \| Lista Morb. 253 (P08, P29, P50-P96) | 16 | `P58`, `P580`, `P581`, `P582`, ... (`P599`) | Ictericia neonatal por hemolises excessivas, prematuridade e outras causas. |
| `nocmat` | Exposicao Fetal/Neonatal a Tabaco, Alcool e Drogas Maternas | Cap. XVI \| Lista Morb. 245 (P00-P04) + 253 | 4 | `P042`, `P043`, `P044`, `P961` | Feto/RN afetados por fumo, alcool ou drogas de dependencia maternas e abstinencia neonatal. |
| `hipotc` | Hipotireoidismo Congenito e Deficiencia Congenita de Iodo | Cap. IV \| Lista Morb. 101-103 (E00-E07) | 7 | `E00`, `E000`, `E001`, `E002`, ... (`E031`) | Deficiencia congenita de iodo e hipotireoidismo congenito (exclui E03 adquirido; foco na triagem neonatal). |

## Bloco 5 - Malformacoes congenitas sentinelas e rastreamento/alto risco pre-natal

| Módulo | Morbidade | Grupo DATASUS (`mxcid10lm`) | Qtd. CIDs | Códigos CID-10 | Justificativa / Escopo |
| :--- | :--- | :--- | :---: | :--- | :--- |
| `microc` | Microcefalia | Cap. XVII \| Lista Morb. 255 (Q00-Q04, Q06-Q07) | 1 | `Q02` | Microcefalia (indicador sentinela de vigilancia congenita, ex.: sindrome congenita do Zika). |
| `espbif` | Espinha Bifida | Cap. XVII \| Lista Morb. 254 (Q05) | 11 | `Q05`, `Q050`, `Q051`, `Q052`, ... (`Q059`) | Espinha bifida com e sem hidrocefalia (sensivel a suplementacao de acido folico no pre-natal). |
| `tuboneur` | Anencefalia, Encefalocele e Hidrocefalia Congenita | Cap. XVII \| Lista Morb. 255 (Q00-Q04, Q06-Q07) | 15 | `Q00`, `Q000`, `Q001`, `Q002`, ... (`Q039`) | Outros defeitos congenitos graves do tubo neural e do sistema nervoso central. |
| `fendalp` | Fenda Labial e/ou Palatina | Cap. XVII \| Lista Morb. 257 (Q35-Q37) | 19 | `Q35`, `Q351`, `Q353`, `Q355`, ... (`Q379`) | Fenda palatina, fenda labial e fenda labial com fenda palatina. |
| `sdown` | Sindrome de Down | Cap. XVII \| Lista Morb. 266 (Q90-Q99) | 5 | `Q90`, `Q900`, `Q901`, `Q902`, `Q909` | Trissomia 21 e Sindrome de Down NE. |
| `cardc` | Malformacoes Congenitas do Coracao | Cap. XVII \| Lista Morb. 256 (Q20-Q28) | 46 | `Q20`, `Q200`, `Q201`, `Q202`, ... (`Q249`) | Malformacoes congenitas das camaras, septos, valvas e outras malformacoes do coracao. |
| `grav_ar` | Supervisao de Gravidez de Alto Risco | Cap. XXI \| Lista Morb. 294 (Z34-Z36) | 11 | `Z35`, `Z350`, `Z351`, `Z352`, ... (`Z359`) | Acompanhamento pre-natal de gravidez de alto risco (historia obstetrica, idade extrema, risco social). |
| `rastr_pn` | Rastreamento Pre-Natal e Achados Anormais Antenatais | Cap. XXI (294) + Cap. XV (242) | 18 | `Z36`, `Z360`, `Z361`, `Z362`, ... (`O289`) | Rastreamento pre-natal (ultrassom, isoimunizacao, genetico) e achados anormais antenatais da mae. |

---

## Resumo quantitativo

- **Módulos já coletados (`config/catalogos/morbidades_cid.json`):** 6 módulos (15 códigos CID)
- **Módulos candidatos de expansão (`config/catalogo_expansao_morbidades.json`):** **47 módulos (311 códigos CID)**, 100% validados em `CID-10-CATEGORIAS.CSV` e `CID-10-SUBCATEGORIAS.CSV`.

