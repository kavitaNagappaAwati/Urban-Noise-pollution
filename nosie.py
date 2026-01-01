from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.classification import LogisticRegression
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import BinaryClassificationEvaluator

# Step 1: Start Spark session
spark = SparkSession.builder.appName("Hotspot Prediction").getOrCreate()

# Step 2: Load CSV
file_path = "/mnt/data/91aeada8-9451-4465-aa53-3fa5d1fa4dfd.csv"
df = spark.read.csv(file_path, header=True, inferSchema=True)

# Step 3: Inspect schema
df.printSchema()
df.show(5)

# Step 4: Set label column name
label_col = "hotspot"  # <- change this to your actual label column

# Step 5: StringIndexer for label (if label is string)
label_indexer = StringIndexer(inputCol=label_col, outputCol="label")

# Step 6: Feature columns (all except label)
feature_cols = [col for col in df.columns if col != label_col]

# Step 7: Assemble features
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")

# Step 8: Choose a classifier
lr = LogisticRegression(featuresCol="features", labelCol="label")

# Step 9: Build pipeline
pipeline = Pipeline(stages=[label_indexer, assembler, lr])

# Step 10: Train-test split
train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)

# Step 11: Train model
model = pipeline.fit(train_df)

# Step 12: Predict
predictions = model.transform(test_df)
predictions.select("features", "label", "prediction", "probability").show(5)

# Step 13: Evaluate
evaluator = BinaryClassificationEvaluator(labelCol="label")
auc = evaluator.evaluate(predictions)
print("Test AUC:", auc)

# Step 14: Stop session
spark.stop()
