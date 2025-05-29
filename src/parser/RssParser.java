package parser;

import java.io.File;
import java.io.IOException;

import feed.*;

import java.io.StringReader;
import java.nio.file.Files;
import java.text.SimpleDateFormat;
import java.util.Date;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;

import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;

public class RssParser extends GeneralParser {
    @Override
    public Feed parser(String feedRssXml) {
        Feed myfeed = new Feed(null);
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            DocumentBuilder docBuilder = factory.newDocumentBuilder();
            
            // Validación básica del XML antes de parsear
            if (feedRssXml == null || feedRssXml.trim().isEmpty()) {
                System.err.println("El feed RSS está vacío o es nulo.");
                return myfeed;
            }

            // Parsear el XML
            Document xmldoc = docBuilder.parse(new InputSource(new StringReader(feedRssXml)));
            xmldoc.getDocumentElement().normalize();

            // Obtener el nombre del sitio (si existe)
            NodeList channel = xmldoc.getElementsByTagName("channel");
            if (channel.getLength() > 0) {
                Element channelElement = (Element) channel.item(0);
                String siteName = getTextContentSafe(channelElement, "title");
                myfeed.setSiteName(siteName);
            }

            // Procesar los items
            NodeList items = xmldoc.getElementsByTagName("item");
            for (int i = 0; i < items.getLength(); i++) {
                Element item = (Element) items.item(i);
                
                // Obtener campos con manejo seguro de nodos nulos
                if(item!= null){
                    String title = getTextContentSafe(item, "title");
                    String text = getTextContentSafe(item, "description");
                    String link = getTextContentSafe(item, "link");
                    String pubDateStr = getTextContentSafe(item, "pubDate");
                

                // Parsear fecha (si existe)
                    Date publicationDate = null;
                    if (pubDateStr != null) {
                        try {
                            SimpleDateFormat formatter = new SimpleDateFormat(
                                "EEE, dd MMM yyyy HH:mm:ss Z", java.util.Locale.ENGLISH
                            );
                            publicationDate = formatter.parse(pubDateStr);
                        } catch (Exception e) {
                            System.err.println("Error parseando fecha: " + e.getMessage());
                        }
                    }
                

                // Crear artículo solo si hay datos mínimos (título o descripción)
                    if (title != null || text != null) {
                        Article article = new Article(title, text, publicationDate, link);
                        myfeed.addArticle(article);
                    }
                }
            }

        } catch (SAXException e) {
            System.err.println("Error en el formato XML del RSS: " + e.getMessage());
        } catch (IOException e) {
            System.err.println("Error de lectura del RSS: " + e.getMessage());
        } catch (Exception e) {
            System.err.println("Error inesperado al parsear RSS: " + e.getMessage());
        }
        return myfeed;
    }

    /**
     * Método auxiliar para obtener el contenido de un nodo de forma segura.
     * Retorna null si el nodo no existe o está vacío.
     */
    private String getTextContentSafe(Element parent, String tagName) {
        NodeList nodeList = parent.getElementsByTagName(tagName);
        if (nodeList.getLength() == 0) {
            return null;
        }
        Node node = nodeList.item(0);
        return node.getTextContent().trim();
    }
    public static void main (File filepath) {
        
        try {
            String feedRssXml = Files.readString(filepath.toPath()); 
            Feed rss = new Feed(null);
            RssParser parsero = new RssParser(); 
            rss = parsero.parser(feedRssXml);
            rss.prettyPrint();
        
        } catch (IOException e) {
            System.err.println("Error leyendo fileoath" + e.getMessage());
        }
    } 
}
