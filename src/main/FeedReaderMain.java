package main;

import scala.Tuple2;
import org.apache.spark.sql.Dataset;
import parser.*;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import java.util.ArrayList;
import java.util.List;
import feed.*;
import subscription.*;
import httpRequest.*;
import namedEntity.*;
import namedEntity.heuristic.*;


public class FeedReaderMain {

    private static void printHelp() {
        System.out.println("Please, call this program in correct way: FeedReader [-ne]");
    }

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
            JavaSparkContext jsc = new JavaSparkContext(spark.sparkContext());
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
            jsc.close();

        } catch (Exception e) {
            System.out.println("Error al parsear la suscripción:");
            e.printStackTrace();
            return;
        }


        if (args.length == 0) {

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
                
                NamedEntity ne=null;
                QuickHeuristic qh = new QuickHeuristic();
                for(Feed feedIterator: feeds){
                    for(Article articleIterator: feedIterator.getArticleList()){
                        articleIterator.computeNamedEntities(qh);
                        int sizeNeList=articleIterator.getSizeNeList();
                        if(sizeNeList>0){
                            ne=articleIterator.getNeFromList(0);
                        }
                    }
                }
                if (ne != null) {
                    for (String h : ne.timesMentioned.keySet()) {
                        if ("Person".equals(qh.getCategory(h))) {
                            PersonEntity person = new PersonEntity(h, qh.getCategory(h), ne.timesMentioned.get(h), qh.getPersonsFirstName(h), h, qh.getPersonsTitle(h));
                            person.prettyPrint();
                        } else if ("Company".equals(qh.getCategory(h))) {
                            CompanyEntity company = new CompanyEntity(h, qh.getCategory(h), ne.timesMentioned.get(h), h, qh.getCompanyMembers(h), qh.getCompanyKind(h)); 
                            company.prettyPrint();
                        } else if ("Country".equals(qh.getCategory(h))) {
                            CountryEntity country = new CountryEntity(h, qh.getCategory(h), ne.timesMentioned.get(h), qh.getCountryPopulation(h), qh.getCountryLanguage(h));
                            country.prettyPrint();
                        }
                    }   
                }
            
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