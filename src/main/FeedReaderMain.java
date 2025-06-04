package main;

import scala.Tuple2;

import org.apache.spark.sql.Dataset;

import parser.*;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.api.java.JavaPairRDD;


import java.util.ArrayList;
import java.util.List;

import feed.*;
import subscription.*;
import httpRequest.*;
import namedEntity.*;
import namedEntity.heuristic.*;
import java.util.Arrays;
import java.util.regex.Pattern;


import java.util.*;
import java.io.*; 

import org.apache.commons.math3.geometry.Space;
import org.apache.spark.sql.catalyst.expressions.PrintToStderr;


public class FeedReaderMain {

    private static void printHelp() {
        System.out.println("Please, call this program in correct way: FeedReader [-ne]");
    }
    private static final Pattern SPACE = Pattern.compile(" ");
    public static void main(String[] args) {
        System.out.println("************* FeedReader version 1.0 *************");
        /*
         * Leer el archivo de suscription por defecto;
         * Llamar al httpRequester para obtenr el feed del servidor
         * Llamar al Parser especifico para extrar los datos necesarios por la
         * aplicacion
         * Llamar al constructor de Feed
         * LLamar al prettyPrint del Feed para ver los articulos del feed en forma
         * legible y amigable para el usuario
         */
        SparkSession spark = SparkSession
                .builder()
                .appName("FeedReader")
                .master("local[*]") // Ejecuta en modo local usando todos los núcleos
                .getOrCreate();



        

        JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());
        List<Feed> feeds = new ArrayList<>();
        try {
            String filepath = "config/subscriptions.json";
            SubscriptionParser parserSub = new SubscriptionParser();
            Subscription subscription = parserSub.parser(filepath);
            int size = subscription.getSubscrptionsSize();

            // Crear una lista de URLs para procesar
            List<String> urls = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                SingleSubscription singlesub = subscription.getSingleSubscription(i);
                String url = singlesub.getUrl();
                String urltype = singlesub.getUrlType();
                if ("rss".equals(urltype)) {
                    for (int j = 0; j < singlesub.getUlrParamsSize(); j++) {
                        String param = singlesub.getUlrParams(j);
                        String urlWithParam = String.format(url, param);
                        urls.add(urlWithParam);
                    }
                }
            }

            // Crear un RDD de las URLs
            
            JavaRDD<String> urlsRDD = jsc.parallelize(urls, 4);

            // Mapear el RDD para realizar las solicitudes HTTP y parsear los feeds
            JavaRDD<Feed> feedsRDD = urlsRDD.map(url -> {
                try {
                    HttpRequester httpreq = new HttpRequester();
                    String feedrssxml = httpreq.getFeedRss(url);
                    if (feedrssxml != null) {
                        RssParser parserRss = new RssParser();
                        return parserRss.parser(feedrssxml);
                    } else {
                        System.err.println("Failed to fetch RSS feed for URL: " + url);
                        return null; // Or return a special "error" Feed object
                    }
                } catch (Exception e) {
                    System.err.println("Error processing URL: " + url + " - " + e.getMessage());
                    e.printStackTrace();
                    return null; // Or return a special "error" Feed object
                }
            });

            // Recolectar los resultados en una lista
            feeds = feedsRDD.collect();
            

        } catch (Exception e) {
            System.out.println("Error al parsear la suscripción:");
            e.printStackTrace();
            return;
        }


        if (args.length == 0) {
            jsc.close();
            for (Feed i : feeds) {
                i.prettyPrint();
            }

        } else if (args.length == 1) {
            /*
             * Leer el archivo de suscription por defecto;
             * Llamar al httpRequester para obtenr el feed del servidor
             * Llamar al Parser especifico para extrar los datos necesarios por la
             * aplicacion
             * Llamar al constructor de Feed
             * Llamar a la heuristica para que compute las entidades nombradas de cada
             * articulos del feed
             * LLamar al prettyPrint de la tabla de entidades nombradas del feed.
             */
            try {
                DumbHeuristic qh = new DumbHeuristic();
                String filepathFeeds = "/Users/lucamaccioni/Documents/paradigmas/lab3/paradigmas25-g35-lab3/src/main/Feeds.txt";
                PrintWriter writer = new PrintWriter(filepathFeeds);
                for (Feed i : feeds){
                    writer.print(i.toString());
                }
                JavaRDD<String> lines = jsc.textFile(filepathFeeds);
                JavaRDD<String> words = lines.flatMap(s -> Arrays.asList(SPACE.split(s)).iterator());
                JavaPairRDD<Tuple2<String,String>, Integer> ones = words.mapToPair(s -> {
                    if (qh.isEntity(s)) {
                        return new Tuple2<>(new Tuple2<>(s,qh.getCategory(s)), 1);
                    } else {
                        return null; // or you can choose to return a special value
                    }
                }).filter(Objects::nonNull); // Filter out null values

                JavaPairRDD <Tuple2<String,String>, Integer> counts = ones.reduceByKey((i1, i2) -> i1 + i2);
                List <Tuple2<Tuple2<String,String>,Integer>> output = counts.collect();
                NamedEntity ne = null; 
               
                for(Tuple2<Tuple2<String,String> ,Integer> tuple : output){
                    if ("Person".equals(tuple._1()._2())) {
                        PersonEntity person = new PersonEntity(tuple._1()._1(),tuple._1()._2() , tuple._2(), qh.getPersonsFirstName(tuple._1()._1()), tuple._1()._1(), qh.getPersonsTitle(tuple._1()._1()));
                        person.prettyPrint();
                    } else if ("Company".equals(tuple._1()._2())) {
                        CompanyEntity company = new CompanyEntity(tuple._1()._1(), tuple._1()._2(), tuple._2(), tuple._1()._1(), qh.getCompanyMembers(tuple._1()._1()), qh.getCompanyKind(tuple._1()._1()));
                        company.prettyPrint();
                    } else if ("Country".equals(tuple._1()._2())) {
                        CountryEntity country = new CountryEntity(tuple._1()._1(), tuple._1()._2(), tuple._2(), qh.getCountryPopulation(tuple._1()._1()), qh.getCountryLanguage(tuple._1()._1()));
                        country.prettyPrint();
                    }

                }
                
                jsc.close(); 
            }catch (Exception e) {
                System.out.println("Error al parsear la suscripción:");
                e.printStackTrace();
                return;

            }

        } else {
            printHelp();
        }
        spark.stop();
        
    }
}
