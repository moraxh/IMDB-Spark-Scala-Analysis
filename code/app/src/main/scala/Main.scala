import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.log4j.{Level, Logger}

object Main extends App {
  val masterUrl = sys.env.getOrElse("SPARK_MASTER_URL", "local[*]")
  
  val spark = SparkSession.builder()
    .appName("IMDB Movies Analysis")
    .master(masterUrl)
    .config("spark.driver.host", "imdb-app")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .getOrCreate()

  Logger.getLogger("org").setLevel(Level.WARN)
  Logger.getLogger("org.apache.spark").setLevel(Level.WARN)
  Logger.getLogger("akka").setLevel(Level.WARN)

  spark.sparkContext.setLogLevel("WARN")
  
  println(s"Spark conectado a: $masterUrl")

  import spark.implicits._

  println("Cargando datos...")

  val moviesPath = "src/data/movies.csv"
  val ratingsPath = "src/data/ratings.csv"

  val movies = spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(moviesPath)

  val ratings = spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(ratingsPath)

  val moviesWithRatings = movies.join(ratings, "imdb_title_id")

  println(s"\nPelículas: ${movies.count()}")
  println(s"\nRatings: ${ratings.count()}")

  // 1. Películas entre un intervalo de años
  def moviesByYearRange(startYear: Int, endYear: Int) = {
    println(s"\nPelículas entre $startYear y $endYear:")
    moviesWithRatings
      .filter($"year".between(startYear, endYear))
      .select("title", "year", "genre", "avg_vote")
      .orderBy($"year".desc)
      .show(20, truncate = false)
  }

  // 2. Películas por puntuación IMDB
  def moviesByRating(minRating: Double) = {
    println(s"\nPelículas con puntuación >= $minRating:")
    moviesWithRatings
      .filter($"avg_vote" >= minRating)
      .select("title", "year", "genre", "avg_vote", "votes")
      .orderBy($"avg_vote".desc, $"votes".desc)
      .show(20, truncate = false)
  }

  // 3. Películas por clasificación
  def moviesByGenre(genre: String) = {
    println(s"\nPelículas de género '$genre':")
    moviesWithRatings
      .filter($"genre".contains(genre))
      .select("title", "year", "genre", "avg_vote", "votes")
      .orderBy($"avg_vote".desc)
      .show(20, truncate = false)
  }

  // 4. Películas por dos clasificaciones
  def moviesByTwoGenres(genre1: String, genre2: String) = {
    println(s"\nPelículas que contienen '$genre1' O '$genre2':")
    moviesWithRatings
      .filter($"genre".contains(genre1) || $"genre".contains(genre2))
      .select("title", "year", "genre", "avg_vote")
      .orderBy($"avg_vote".desc)
      .show(20, truncate = false)
  }

  // 5. Buscador de titulo por patrón
  def moviesByNamePattern(pattern: String) = {
    println(s"\nPelículas que contienen '$pattern' en el título:")
    moviesWithRatings
      .filter($"title".like(s"%$pattern%"))
      .select("title", "year", "genre", "avg_vote")
      .orderBy($"avg_vote".desc)
      .show(20, truncate = false)
  }

  // 6. Películas por año, género y calificación
  def moviesFiltered(startYear: Int, endYear: Int, genre: String, minRating: Double) = {
    println(s"\nPelículas entre $startYear-$endYear, género '$genre', rating >= $minRating:")
    moviesWithRatings
      .filter($"year".between(startYear, endYear))
      .filter($"genre".contains(genre))
      .filter($"avg_vote" >= minRating)
      .select("title", "year", "genre", "avg_vote", "votes")
      .orderBy($"avg_vote".desc, $"year".desc)
      .show(20, truncate = false)
  }

  // 7. Películas de un determinado actor
  def moviesByActor(actorName: String) = {
    println(s"\nPelículas del actor '$actorName':")
    moviesWithRatings
      .filter($"actors".contains(actorName))
      .select("title", "year", "actors", "avg_vote", "votes")
      .orderBy($"avg_vote".desc)
      .show(20, truncate = false)
  }

  // 8. Películas de actor en intervalo de años
  def moviesByActorAndYears(actorName: String, startYear: Int, endYear: Int) = {
    println(s"\nPelículas de '$actorName' entre $startYear-$endYear:")
    moviesWithRatings
      .filter($"actors".contains(actorName))
      .filter($"year".between(startYear, endYear))
      .select("title", "year", "actors", "avg_vote", "votes")
      .orderBy($"avg_vote".desc)
      .show(20, truncate = false)
  }

  // 9. Películas de actor con filtros completos
  def moviesByActorComplete(actorName: String, startYear: Int, endYear: Int, genre: String) = {
    println(s"\nPelículas de '$actorName' ($startYear-$endYear, género '$genre'):")
    moviesWithRatings
      .filter($"actors".contains(actorName))
      .filter($"year".between(startYear, endYear))
      .filter($"genre".contains(genre))
      .select("title", "year", "genre", "actors", "avg_vote", "votes")
      .orderBy($"avg_vote".desc)
      .show(20, truncate = false)
  }

  println("\n" + "="*60)

  moviesByYearRange(2010, 2020)
  moviesByRating(8.0)
  moviesByGenre("Drama")
  moviesByTwoGenres("Horror", "Drama")
  moviesByNamePattern("The")
  moviesFiltered(2015, 2020, "Action", 7.0)
  moviesByActor("Tom Hanks")
  moviesByActorAndYears("Leonardo DiCaprio", 2010, 2020)
  moviesByActorComplete("Brad Pitt", 2010, 2020, "Drama")

  spark.stop()
}
