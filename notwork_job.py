from pyspark.sql import SparkSession

if __name__ == "__main__":
    spark = SparkSession.builder.appName("SimpleApp").getOrCreate()
    dict_authors = [
        {"id": 1,
        "surname": "Пушкин"},
        {"id": 2,
        "surname": "Грибоедов"},
        {"id": 3,
        "surname": "Толстой"},
    ]

    dict_books = [
    {"id": 1,
    "title": "Евгений Онегин",
    "author_id": 1},
    {"id": 2,
    "title": "Горе от ума",
    "author_id": 2},
    {"id": 3,
    "title": "Война и мир",
    "author_id": 3},
        {"id": 4,
    "title": "Зимний вечер",
    "author_id": 1},
    ]

    df_authors = spark.createDataFrame(dict_authors)
    df_books = spark.createDataFrame(dict_books)

    print(df_authors.show())
    print(df_books.show())

    df_output = df_authors.join(df_books, df_authors.id == df_books.author_id, "inner").select(df_books.title, df_authors.surname)

    print(df_output.show())

    spark.stop()