package com.mycompany.lab_10_oop;
import java.io.*;
import java.util.*;
import java.util.concurrent.*;

// Класс фильма
class Movie {
    private int id;
    private String title;
    private String genre;
    private int year;
    private double rating;

    public Movie(int id, String title, String genre,
                 int year, double rating) {
        this.id = id;
        this.title = title;
        this.genre = genre;
        this.year = year;
        this.rating = rating;
    }

    public int getId() {
        return id;
    }

    public double getRating() {
        return rating;
    }

    @Override
    public String toString() {
        return "Movie{id=" + id +
                ", title='" + title + '\'' +
                ", genre='" + genre + '\'' +
                ", year=" + year +
                ", rating=" + rating + '}';
    }
}

// Класс загрузки CSV-файла
class MovieLoader implements Callable<List<Movie>> {

    private String fileName;

    public MovieLoader(String fileName) {
        this.fileName = fileName;
    }

    @Override
    public List<Movie> call() throws Exception {

        long startTime = System.currentTimeMillis();

        List<Movie> movies = new ArrayList<>();

        try (BufferedReader reader =
                     new BufferedReader(new FileReader(fileName))) {

            String line;

            // Пропускаем заголовок CSV
            reader.readLine();

            while ((line = reader.readLine()) != null) {

                String[] data = line.split(",");

                if (data.length < 5) {
                    continue;
                }

                try {
                    int id = Integer.parseInt(data[0].trim());
                    String title = data[1].trim();
                    String genre = data[2].trim();
                    int year = Integer.parseInt(data[3].trim());
                    double rating = Double.parseDouble(data[4].trim());

                    // Фильтр: рейтинг больше 7.0
                    if (rating > 7.0) {
                        Movie movie = new Movie(
                                id, title, genre, year, rating
                        );

                        movies.add(movie);
                    }

                } catch (NumberFormatException e) {
                    System.err.println(
                            "Ошибка парсинга строки: " + line
                    );
                }
            }
        }

        long endTime = System.currentTimeMillis();

        System.out.println(
                "Файл " + fileName +
                ": " + movies.size() +
                " фильмов, " +
                (endTime - startTime) + " мс"
        );

        return movies;
    }
}

// Главный класс
public class Lab_10_oop {

    private static final String[] FILES = {
            "data/movies1.csv",
            "data/movies2.csv",
            "data/movies3.csv",
            "data/movies4.csv",
            "data/movies5.csv",
            "data/movies6.csv"
    };

    private static final int THREADS = 3;

    private static final int TIMEOUT = 20;

    public static void main(String[] args) {

        // 1. Последовательная загрузка
        System.out.println("=== Последовательная загрузка ===");

        long sequentialStart = System.currentTimeMillis();

        List<Movie> sequentialMovies = new ArrayList<>();

        for (String file : FILES) {

            try {
                MovieLoader loader = new MovieLoader(file);

                List<Movie> movies = loader.call();

                sequentialMovies.addAll(movies);

            } catch (Exception e) {
                System.err.println(
                        "Ошибка загрузки " + file +
                        ": " + e.getMessage()
                );
            }
        }

        long sequentialEnd = System.currentTimeMillis();

        long sequentialTime = sequentialEnd - sequentialStart;

        System.out.println(
                "Всего фильмов: " + sequentialMovies.size()
        );

        System.out.println(
                "Время: " + sequentialTime + " мс"
        );


        // 2. Параллельная загрузка
        System.out.println("\n=== Параллельная загрузка (3 потока) ===");

        long parallelStart = System.currentTimeMillis();

        ExecutorService executor =
                Executors.newFixedThreadPool(THREADS);

        List<Future<List<Movie>>> futures = new ArrayList<>();

        // Отправляем задачи в пул потоков
        for (String file : FILES) {

            Callable<List<Movie>> task =
                    new MovieLoader(file);

            Future<List<Movie>> future =
                    executor.submit(task);

            futures.add(future);
        }

        List<Movie> parallelMovies = new ArrayList<>();

        // Получаем результаты через Future.get()
        for (int i = 0; i < futures.size(); i++) {

            Future<List<Movie>> future = futures.get(i);

            try {

                List<Movie> movies =
                        future.get(TIMEOUT, TimeUnit.SECONDS);

                parallelMovies.addAll(movies);

            } catch (TimeoutException e) {

                future.cancel(true);

                System.err.println(
                        "Таймаут! Файл " + FILES[i] +
                        " загружается дольше 20 секунд."
                );

            } catch (ExecutionException e) {

                System.err.println(
                        "Ошибка загрузки файла " + FILES[i] +
                        ": " + e.getCause()
                );

            } catch (InterruptedException e) {

                Thread.currentThread().interrupt();

                System.err.println(
                        "Ожидание загрузки было прервано."
                );

                break;
            }
        }

        // Завершаем работу пула
        executor.shutdown();

        try {

            if (!executor.awaitTermination(20, TimeUnit.SECONDS)) {

                executor.shutdownNow();

                System.err.println(
                        "Пул потоков принудительно остановлен."
                );
            }

        } catch (InterruptedException e) {

            executor.shutdownNow();

            Thread.currentThread().interrupt();
        }

        // 3. Удаление дубликатов по ID
        Map<Integer, Movie> uniqueMovies = new LinkedHashMap<>();

        for (Movie movie : parallelMovies) {
            uniqueMovies.putIfAbsent(movie.getId(), movie);
        }

        List<Movie> result =
                new ArrayList<>(uniqueMovies.values());

        long parallelEnd = System.currentTimeMillis();

        long parallelTime = parallelEnd - parallelStart;

        System.out.println(
                "Всего фильмов: " + parallelMovies.size()
        );

        System.out.println(
                "После удаления дубликатов: " + result.size()
        );

        System.out.println(
                "Время: " + parallelTime + " мс"
        );


        // 4. Сравнение результатов
        System.out.println("\n=== Сравнение ===");

        if (parallelTime > 0) {

            double speedup =
                    (double) sequentialTime / parallelTime;

            System.out.printf(
                    Locale.US,
                    "Ускорение: %.2fx%n",
                    speedup
            );

        } else {

            System.out.println(
                    "Время выполнения слишком мало для расчета."
            );
        }

        System.out.println("\nЗагрузка завершена!");
    }
}
