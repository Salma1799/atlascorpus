"""Features du classifieur de langue (communes à l'entraînement et à l'inférence).

Idée : la Darija se reconnaît à ses suites de caractères (n-grammes), à ses mots
fréquents (واش, بزاف, دابا...) et, en lettres latines (arabizi), aux chiffres 3/7/9
utilisés comme lettres (3 = ع, 7 = ح, 9 = ق).
"""
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import SQLTransformer, NGram, HashingTF, IDF, VectorAssembler

DARIJA_MARKERS = ("واش|بغيت|كاين|ديال|دابا|شنو|علاش|بزاف|غادي|راه|هاد|ماشي|مزيان|عافاك|شحال|"
                  "wach|bghit|kayn|dial|daba|chno|3lach|bzaf|ghadi|rah|had|machi|mzyan|3afak|ch7al")

FEATURES_SQL = f"""
SELECT *,
  filter(split(lower(text), ''), c -> c != '')                                   AS chars,
  length(regexp_replace(text, '[^\\\\x{{0600}}-\\\\x{{06FF}}]', '')) / greatest(length(text), 1) AS ar_ratio,
  length(regexp_replace(lower(text), '[^a-z]', '')) / greatest(length(text), 1)  AS latin_ratio,
  regexp_count(lower(text), '[a-z][379]|[379][a-z]')                             AS arabizi_digits,
  regexp_count(lower(text), '({DARIJA_MARKERS})')                                AS darija_markers,
  log1p(length(text))                                                            AS log_len
FROM __THIS__
"""


def build_pipeline(label_col: str = "label_idx") -> Pipeline:
    feats = SQLTransformer(statement=FEATURES_SQL)
    ng2 = NGram(n=2, inputCol="chars", outputCol="ng2")
    ng3 = NGram(n=3, inputCol="chars", outputCol="ng3")
    tf2 = HashingTF(inputCol="ng2", outputCol="tf2", numFeatures=1 << 15)
    tf3 = HashingTF(inputCol="ng3", outputCol="tf3", numFeatures=1 << 16)
    idf2 = IDF(inputCol="tf2", outputCol="idf2")
    idf3 = IDF(inputCol="tf3", outputCol="idf3")
    vec = VectorAssembler(inputCols=["idf2", "idf3", "ar_ratio", "latin_ratio", "arabizi_digits",
                                     "darija_markers", "log_len"], outputCol="features")
    lr = LogisticRegression(featuresCol="features", labelCol=label_col, maxIter=60,
                            regParam=0.02, elasticNetParam=0.0, family="multinomial")
    return Pipeline(stages=[feats, ng2, ng3, tf2, tf3, idf2, idf3, vec, lr])
