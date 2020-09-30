
# Introduction 

The first application written with Clusternet was an example to produce weights for terms in a corpus of ascii books. The example is developed using 3 steps to transform the results in separate MapReduce Jobs. This example can actually be run in any Hadoop cluster.

## TF-IDF Algorithm 

The term frequency, inverted document frequency is a well-known information retrieval algorithm for giving weights for terms of documents. It is important to note that the algorithm must not consider stop words, and for this reason, we will be using filtering the terms in the input for the algorithm with the Google Stop words. The algorithm is described as follows:

```
weight(t,d) = tf * idf
tf = # terms t in (d) / total # of terms in (d) = tf
idf = log_10( # documents in Corpus / df (t) ) = log_10(N/dft)
```

The term frequency of term (t) in document (d) is defined as the number of times that (t) occurs in (d). We want to use tf when computing query-document match scores. But how? Raw term frequency is not what we want: A document with 10 occurrences of the term is more relevant than a document with one occurrence of the term. But not 10 times more relevant. Relevance does not increase proportionally with term frequency.

Document frequency is related to how many documents a term appeared. Rare terms are more informative than frequent terms, on the contrary to stop words. Consider a term in the query that is rare in the collection (e.g.,arachnocentric), a document containing this term is very likely to be relevant to the query for "arachnocentric". We want a high weight for rare terms like "arachnocentric".

Consider a query term that is frequent in the collection (e.g., high, increase, line) A document containing such a term is more likely to be relevant than a document that doesn’t, but it’s not a sure indicator of relevance. We will use document frequency (df) to capture this in the score. For frequent terms, we want positive weights for words like high, increase, and line, but lower weights than for rare terms. df (≤N) is the number of documents that contain the term.

idf (inverse document frequency) of (t) is use log(N/dft) instead of N/dft to “dampen” the effect of idf. The tf-idf weight of a term is the product of its tf weight and its idf weight. Best known weighting scheme in information retrieval. Note: the “-” in tf-idf is a hyphen, not a minus sign! tf-idf weighting increases with the number of occurrences within a document and increases with the rarity of the term in the collection.

## The input data 

We are going to use ascii books downloaded from the Gutenberg project. If you want to run them from the local file-system, then you just simply need to use a configuration parameter "local" mapred.job.tracker, and the "file:///" to the fs.default.name one.

If you are going to run the jobs using the hadoop cluster, then you need first to push the data into the cluster HDFS using the command "hadoop fs -copyFromLocal".

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ /u1/clusternet-working/runtime/bin/hadoop fs -copyFromLocal /tmp/books/ books
```

Then, you can verify if the directory and its contents were uploaded into HDFS:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ /u1/clusternet-working/runtime/bin/hadoop fs -ls books
Found 10 items
-rw-r--r--   1 hadoop supergroup     597586 2010-12-31 15:08 /user/hadoop/books/adventures-huckleberry-finn.txt
-rw-r--r--   1 hadoop supergroup     874598 2010-12-31 15:08 /user/hadoop/books/dracula-bram-stoker.txt
-rw-r--r--   1 hadoop supergroup    3322643 2010-12-31 15:08 /user/hadoop/books/les-liserables.txt
-rw-r--r--   1 hadoop supergroup     704139 2010-12-31 15:08 /user/hadoop/books/pride-prejudice.txt
-rw-r--r--   1 hadoop supergroup     590077 2010-12-31 15:08 /user/hadoop/books/the-adventures-sherlock-holmes.txt
-rw-r--r--   1 hadoop supergroup    4445256 2010-12-31 15:08 /user/hadoop/books/the-bible-old-new-testments.txt
-rw-r--r--   1 hadoop supergroup    2685984 2010-12-31 15:08 /user/hadoop/books/the-count-of-monte-cristo.txt
-rw-r--r--   1 hadoop supergroup    1423801 2010-12-31 15:08 /user/hadoop/books/the-notebooks-leonardo-da-vinci.txt
-rw-r--r--   1 hadoop supergroup    1346250 2010-12-31 15:08 /user/hadoop/books/the-three-musketeers.txt
-rw-r--r--   1 hadoop supergroup    1573112 2010-12-31 15:08 /user/hadoop/books/ulisses.txt
```

Depending on each of those, you may choose to use the configuration described above.

## Planning the Jobs 

We can divide the implementation into steps for each phase. Let's take each part.

In order to calculate the term frequency, we need to construct the word count for the term frequency. Then, to calculate the idf we need to count the total number of terms in a document, as well as the total number of documents in the corpus.

* Term Frequency: Count how many times a given term occurs in a document.
* Word count in documents: count the total number of terms in the document
* Total Number of documents: with the calculation of the tf-idf,

### Term Frequency 

The implementation of the driver, the mapper and reducer classes are located at the following URL:

```
http://hadoop-clusternet.googlecode.com/svn-history/r36/trunk/clusternet/apps/dooplogs/src/tfidf/WordFrequenceInDocument.java
```

The class WordFrequenceInDocument is a driver containing the Mapper and Reducer classes as static members: WordFrequenceInDocMapper and WordFrequenceInDocReducer. The idea of each of them is to get the terms in each document and count once, and then sum the total values:

```
 * MAP: [term-1, term-2, ...] book.txt -> term1@book.txt -> 1, term-2@book.txt -> 1 
 * REDUCE: [term-1@book.txt -> 23, term-2@book.txt -> 13, ...] 
```

The implementation of the classes are below. The output of the processing will be created at the directory "1-word-freq" of the file-system selected by the configuration or overwritten by the "-conf" parameter. The Google stopwords are used to filter the input and discard any occurrence of them in the calculation. 

```java
package tfidf;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * WordFrequenceInDocument Creates the index of the words in documents, 
 * mapping each of them to their frequency.
 * 
 * Used Hadoop 0.20.2+737
 * 
 * @author Marcello de Sales (marcello.desales@gmail.com)
 */
public class WordFrequenceInDocument extends Configured implements Tool {

    // where to put the data in hdfs when we're done
    private static final String OUTPUT_PATH = "1-word-freq";

    public static class WordFrequenceInDocMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

        /**
         * Google's search Stopwords
         */
        private static Set<String> googleStopwords;

        static {
            googleStopwords = new HashSet<String>();
            googleStopwords.add("I"); googleStopwords.add("a"); googleStopwords.add("about");
            googleStopwords.add("an"); googleStopwords.add("are"); googleStopwords.add("as");
            googleStopwords.add("at"); googleStopwords.add("be"); googleStopwords.add("by");
            googleStopwords.add("com"); googleStopwords.add("de"); googleStopwords.add("en");
            googleStopwords.add("for"); googleStopwords.add("from"); googleStopwords.add("how");
            googleStopwords.add("in"); googleStopwords.add("is"); googleStopwords.add("it");
            googleStopwords.add("la"); googleStopwords.add("of"); googleStopwords.add("on");
            googleStopwords.add("or"); googleStopwords.add("that"); googleStopwords.add("the");
            googleStopwords.add("this"); googleStopwords.add("to"); googleStopwords.add("was");
            googleStopwords.add("what"); googleStopwords.add("when"); googleStopwords.add("where"); 
            googleStopwords.add("who"); googleStopwords.add("will"); googleStopwords.add("with");
            googleStopwords.add("and"); googleStopwords.add("the"); googleStopwords.add("www");
        }

        /**
         * Pattern used to select the words
         */
        private static final Pattern PATTERN = Pattern.compile("\\w+");
        /**
         * Default word 
         */
        private Text word = new Text();
        /**
         * Default single counter
         */
        private IntWritable singleCount = new IntWritable(1);

        public WordFrequenceInDocMapper() {
        }

        /**
         * @param key is the byte offset of the current line in the file;
         * @param value is the line from the file
         * @param output has the method "collect()" to output the key,value pair
         * @param reporter allows us to retrieve some information about the job (like the current filename) 
         * 
         *     POST-CONDITION: Output <"word", "filename@offset"> pairs
         */
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            // Compile all the words using regex

            Matcher m = PATTERN.matcher(value.toString());

            // Get the name of the file from the input-split in the context
            String fileName = ((FileSplit) context.getInputSplit()).getPath().getName();

            // build the values and write <k,v> pairs through the context
            StringBuilder valueBuilder = new StringBuilder();
            while (m.find()) {
                String matchedKey = m.group().toLowerCase();
                // remove names starting with non letters, digits, considered stopwords or containing other chars
                if (!Character.isLetter(matchedKey.charAt(0)) || Character.isDigit(matchedKey.charAt(0))
                        || googleStopwords.contains(matchedKey) || matchedKey.contains("_") || 
                            matchedKey.length() < 3) {
                    continue;
                }
                valueBuilder.append(matchedKey);
                valueBuilder.append("@");
                valueBuilder.append(fileName);
                // emit the partial <k,v>
                this.word.set(valueBuilder.toString());
                context.write(this.word, this.singleCount);
                valueBuilder.setLength(0);
            }
        }
    }

    public static class WordFrequenceInDocReducer extends Reducer<Text, IntWritable, Text, IntWritable> {

        private IntWritable wordSum = new IntWritable();
        
        public WordFrequenceInDocReducer() {
        }

        /**
         * @param key is the key of the mapper
         * @param values are all the values aggregated during the mapping phase
         * @param context contains the context of the job run
         * 
         *      PRE-CONDITION: receive a list of <"word@filename",[1, 1, 1, ...]> pairs 
         *        <"marcello@a.txt", [1, 1]> 
         *        
         *      POST-CONDITION: emit the output a single key-value where the sum of the occurrences. 
         *        <"marcello@a.txt", 2>
         */
        protected void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, 
                 InterruptedException {

            int sum = 0;
            for (IntWritable val : values) {
                sum += val.get();
            }
            //write the key and the adjusted value (removing the last comma)
            this.wordSum.set(sum);
            context.write(key, this.wordSum);
        }
    }

    public int run(String[] args) throws Exception {

        Configuration conf = getConf();
        Job job = new Job(conf, "Word Frequence In Document");

        job.setJarByClass(WordFrequenceInDocument.class);
        job.setMapperClass(WordFrequenceInDocMapper.class);
        job.setReducerClass(WordFrequenceInDocReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(OUTPUT_PATH));

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int res = ToolRunner.run(new Configuration(), new WordFrequenceInDocument(), args);
        System.exit(res);
    }
}
```

### Word Counts in Documents 

The implementation of the count of the words in documents reads the input from the directory "1-word-freq" created in by the execution of the previous job. The implementing class is located at the URL:

```
http://hadoop-clusternet.googlecode.com/svn-history/r36/trunk/clusternet/apps/dooplogs/src/tfidf/WordCountsInDocuments.java
```

The processing of the word counts is saved in the directory "2-word-counts". The counts will output the result of the total terms in each document.

```
 * MAP: [term-1@book.txt -> 23, term-2@book.txt -> 13, ...] -> book.txt->[term-1=23, term-2=13]
 * REDUCE: [term-1@book.txt, 23/TOTAL in book.txt, term-2@book.txt 13/TOTAL, ...] 
```

```java
package tfidf;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * WordCountsInDocuments counts the total number of words in each document and 
 * produces data with the relative and total number of words for each document.
 * 
 * @author Marcello de Sales (mdesales)
 */
public class WordCountsInDocuments extends Configured implements Tool {

    // where to put the data in hdfs when we're done
    private static final String OUTPUT_PATH = "2-word-counts";

    // where to read the data from.
    private static final String INPUT_PATH = "1-word-freq";

    public static class WordCountsForDocsMapper extends Mapper<LongWritable, Text, Text, Text> {

        private Text docName = new Text();
        private Text wordAndCount = new Text();

        public WordCountsForDocsMapper() {
        }

        /**
         * @param key is the byte offset of the current line in the file;
         * @param value is the line from the file
         * @param context
         * 
         *     PRE-CONDITION: aa@leornardo-davinci-all.txt    1
         *                    aaron@all-shakespeare   98
         *                    ab@leornardo-davinci-all.txt    3
         * 
         *     POST-CONDITION: Output <"all-shakespeare", "aaron=98"> pairs
         */
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] wordAndDocCounter = value.toString().split("\t");
            String[] wordAndDoc = wordAndDocCounter[0].split("@");
            this.docName.set(wordAndDoc[1]);
            this.wordAndCount.set(wordAndDoc[0] + "=" + wordAndDocCounter[1]);
            context.write(this.docName, this.wordAndCount);
        }
    }

    public static class WordCountsForDocsReducer extends Reducer<Text, Text, Text, Text> {

        private Text wordAtDoc = new Text();
        private Text wordAvar = new Text();

        public WordCountsForDocsReducer() {
        }

        /**
         * @param key is the key of the mapper
         * @param values are all the values aggregated during the mapping phase
         * @param context contains the context of the job run 
         * 
         *        PRE-CONDITION: receive a list of <document, ["word=n", "word-b=x"]>
         *            pairs <"a.txt", ["word1=3", "word2=5", "word3=5"]> 
         *            
         *       POST-CONDITION: <"word1@a.txt, 3/13">,
         *            <"word2@a.txt, 5/13">
         */
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            int sumOfWordsInDocument = 0;
            Map<String, Integer> tempCounter = new HashMap<String, Integer>();
            for (Text val : values) {
                String[] wordCounter = val.toString().split("=");
                tempCounter.put(wordCounter[0], Integer.valueOf(wordCounter[1]));
                sumOfWordsInDocument += Integer.parseInt(val.toString().split("=")[1]);
            }
            for (String wordKey : tempCounter.keySet()) {
                this.wordAtDoc.set(wordKey + "@" + key.toString());
                this.wordAvar.set(tempCounter.get(wordKey) + "/" + sumOfWordsInDocument);
                context.write(this.wordAtDoc, this.wordAvar);
            }
        }
    }

    public int run(String[] args) throws Exception {

        Configuration conf = getConf();
        Job job = new Job(conf, "Words Counts");

        job.setJarByClass(WordCountsInDocuments.class);
        job.setMapperClass(WordCountsForDocsMapper.class);
        job.setReducerClass(WordCountsForDocsReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(INPUT_PATH));
        FileOutputFormat.setOutputPath(job, new Path(OUTPUT_PATH));

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int res = ToolRunner.run(new Configuration(), new WordCountsInDocuments(), args);
        System.exit(res);
    }
}
```

### Document Frequency and TF-IDF calculation 

The document frequency and the calculation of the TF-IDF is implemented in the following class:

```
https://github.com/marcellodesales/hadoop-clusternet/blob/master/apps/dooplogs/src/tfidf/WordsInCorpusTFIDF.java
```

The input will consider the output of the previous job in the directory "2-word-counts" and output the results into the directory chosen by the user as the second parameter to the application. Actually, the user will be running this class with the hadoop client. The calculation is implemented in the Reducer class and uses a trick to get the total number of documents in the corpus: using the file-system class to retrieve the total number of documents in the directory.

```
 * MAP: <"word@doc1#D"> 
 * REDUCER: <"word@doc1#D, [d/D, f/F, TF-IDF]">, <"word2@a.txt, [5/13,  34/330494, 0.0004553]"> 
```

Take a look at the implementation of the main method of this class to verify the arguments are used and how the configuration parameter is sent from the job to the executing Reducer class.

```java
package tfidf;

import java.io.IOException;
import java.text.DecimalFormat;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * WordsInCorpusTFIDF Creates the weights of the words in documents.
 * 
 * @author Marcello de Sales (marcello.desales@gmail.com)
 */
public class WordsInCorpusTFIDF extends Configured implements Tool {
    
    // where to put the data in hdfs when we're done
    private static final String OUTPUT_PATH = "1-word-freq";
    
    // where to put the data in hdfs when we're done
    private static final String OUTPUT_PATH_2 = "2-word-counts";

    public static class WordsInCorpusTFIDFMapper extends Mapper<LongWritable, Text, Text, Text> {

        public WordsInCorpusTFIDFMapper() {
        }

        private Text wordAndDoc = new Text();
        private Text wordAndCounters = new Text();

        /**
         * @param key is the byte offset of the current line in the file;
         * @param value is the line from the file
         * @param output has the method "collect()" to output the key,value pair
         * @param reporter allows us to retrieve some information about the job (like the current filename) 
         * 
         *     PRE-CONDITION: marcello@book.txt    3/1500
         *     POST-CONDITION: marcello, book.txt=3/1500,1
         */
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] wordAndCounters = value.toString().split("\t");
            String[] wordAndDoc = wordAndCounters[0].split("@");  //3/1500
            this.wordAndDoc.set(new Text(wordAndDoc[0]));
            this.wordAndCounters.set(wordAndDoc[1] + "=" + wordAndCounters[1]);
            context.write(this.wordAndDoc, this.wordAndCounters);
        }
    }

    public static class WordsInCorpusTFIDFReducer extends Reducer<Text, Text, Text, Text> {

        private static final DecimalFormat DF = new DecimalFormat("###.########");

        private Text wordAtDocument = new Text();

        private Text tfidfCounts = new Text();

        public WordsInCorpusTFIDFReducer() {
        }

        /**
         * @param key is the key of the mapper
         * @param values are all the values aggregated during the mapping phase
         * @param context contains the context of the job run 
         * PRE-CONDITION: receive a list of <word, ["doc1=n1/N1", "doc2=n2/N2"]> 
         * POST-CONDITION: <"word@doc1#D, [d/D, f/total, TF-IDF]">, <"word2@a.txt, [5/13,  34/330494, 0.0004553]"> 
         */
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException,
                InterruptedException {

            // get the number of documents indirectly from the file-system
            int numberOfDocumentsInCorpus = context.getConfiguration().getInt("numberOfDocsInCorpus", 0);
            // total frequency of this word
            int numberOfDocumentsInCorpusWhereKeyAppears = 0;
            Map<String, String> tempFrequencies = new HashMap<String, String>();
            for (Text val : values) {
                String[] documentAndFrequencies = val.toString().split("=");
                // in case the counter of the words is > 0
                if (Integer.parseInt(documentAndFrequencies[1].split("/")[0]) > 0) {
                    numberOfDocumentsInCorpusWhereKeyAppears++;
                }
                tempFrequencies.put(documentAndFrequencies[0], documentAndFrequencies[1]);
            }
            for (String document : tempFrequencies.keySet()) {
                String[] wordFrequenceAndTotalWords = tempFrequencies.get(document).split("/");

                // Term frequency is the quotient of the number occurrences of the term in document and the total 
                // number of terms in document
                double tf = Double.valueOf(Double.valueOf(wordFrequenceAndTotalWords[0])
                        / Double.valueOf(wordFrequenceAndTotalWords[1]));

                // inverse document frequency quotient between the number of docs in corpus and number of docs the 
                // term appears Normalize the value in case the number of appearances is 0.
                double idf = Math.log10((double) numberOfDocumentsInCorpus / 
                   (double) ((numberOfDocumentsInCorpusWhereKeyAppears == 0 ? 1 : 0) + 
                         numberOfDocumentsInCorpusWhereKeyAppears));

                double tfIdf = tf * idf;

                this.wordAtDocument.set(key + "@" + document);
                this.tfidfCounts.set("[" + numberOfDocumentsInCorpusWhereKeyAppears + "/"
                        + numberOfDocumentsInCorpus + " , " + wordFrequenceAndTotalWords[0] + "/"
                        + wordFrequenceAndTotalWords[1] + " , " + DF.format(tfIdf) + "]");

                context.write(this.wordAtDocument, this.tfidfCounts);
            }
        }
    }

    /* (non-Javadoc)
     * @see org.apache.hadoop.util.Tool#run(java.lang.String[])
     */
    public int run(String[] args) throws Exception {

        Configuration conf = getConf();
        FileSystem fs = FileSystem.get(conf);

        if (args[0] == null || args[1] == null) {
            System.out.println("You need to provide the arguments of the input and output");
            System.out.println(WordsInCorpusTFIDF.class.getSimpleName() + " prot:///path/to/input prot:///path/output");
            System.out.println(WordsInCorpusTFIDF.class.getSimpleName() + " -conf  /path/to/input /path/to/output");
        }

        Path userInputPath = new Path(args[0]);

        // Remove the user's output path
        Path userOutputPath = new Path(args[1]);
        if (fs.exists(userOutputPath)) {
            fs.delete(userOutputPath, true);
        }

        // Remove the phrase of word frequency path
        Path wordFreqPath = new Path(OUTPUT_PATH);
        if (fs.exists(wordFreqPath)) {
            fs.delete(wordFreqPath, true);
        }

        // Remove the phase of word counts path
        Path wordCountsPath = new Path(OUTPUT_PATH_2);
        if (fs.exists(wordCountsPath)) {
            fs.delete(wordCountsPath, true);
        }

        //Getting the number of documents from the user's input directory.
        FileStatus[] userFilesStatusList = fs.listStatus(userInputPath);
        final int numberOfUserInputFiles = userFilesStatusList.length;
        String[] fileNames = new String[numberOfUserInputFiles];
        for (int i = 0; i < numberOfUserInputFiles; i++) {
            fileNames[i] = userFilesStatusList[i].getPath().getName(); 
        }

        Job job = new Job(conf, "Word Frequence In Document");
        job.setJarByClass(WordFrequenceInDocument.class);
        job.setMapperClass(WordFrequenceInDocument.WordFrequenceInDocMapper.class);
        job.setReducerClass(WordFrequenceInDocument.WordFrequenceInDocReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        TextInputFormat.addInputPath(job, userInputPath);
        TextOutputFormat.setOutputPath(job, new Path(OUTPUT_PATH));

        job.waitForCompletion(true);

        Configuration conf2 = getConf();
        conf2.setStrings("documentsInCorpusList", fileNames);
        Job job2 = new Job(conf2, "Words Counts");
        job2.setJarByClass(WordCountsInDocuments.class);
        job2.setMapperClass(WordCountsInDocuments.WordCountsForDocsMapper.class);
        job2.setReducerClass(WordCountsInDocuments.WordCountsForDocsReducer.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(Text.class);
        job2.setInputFormatClass(TextInputFormat.class);
        job2.setOutputFormatClass(TextOutputFormat.class);
        TextInputFormat.addInputPath(job2, new Path(OUTPUT_PATH));
        TextOutputFormat.setOutputPath(job2, new Path(OUTPUT_PATH_2));

        job2.waitForCompletion(true);

        Configuration conf3 = getConf();
        conf3.setInt("numberOfDocsInCorpus", numberOfUserInputFiles);
        Job job3 = new Job(conf3, "TF-IDF of Words in Corpus");
        job3.setJarByClass(WordsInCorpusTFIDF.class);
        job3.setMapperClass(WordsInCorpusTFIDFMapper.class);
        job3.setReducerClass(WordsInCorpusTFIDFReducer.class);
        job3.setOutputKeyClass(Text.class);
        job3.setOutputValueClass(Text.class);
        job3.setInputFormatClass(TextInputFormat.class);
        job3.setOutputFormatClass(TextOutputFormat.class);
        TextInputFormat.addInputPath(job3, new Path(OUTPUT_PATH_2));
        TextOutputFormat.setOutputPath(job3, userOutputPath);

        return job3.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int res = ToolRunner.run(new Configuration(), new WordsInCorpusTFIDF(), args);
        System.exit(res);
    }
}
```

## Generating the MapReduce Job "jar" 

In the application directory, run the "ant" application to compile and package the MapReduce job in a "jar".

```shell
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ ant
Buildfile: /u1/clusternet-working/apps/dooplogs/build.xml

clean:
   [delete] Deleting directory /u1/clusternet-working/apps/dooplogs/bin
   [delete] Deleting: /u1/clusternet-working/apps/dooplogs/dooplogs.jar

compile:
    [mkdir] Created dir: /u1/clusternet-working/apps/dooplogs/bin
    [javac] /u1/clusternet-working/apps/dooplogs/build.xml:22: warning: 'includeantruntime' was not set, defaulting to build.sysclasspath=last; set to false for repeatable builds
    [javac] Compiling 19 source files to /u1/clusternet-working/apps/dooplogs/bin
    [javac] Note: /u1/clusternet-working/apps/dooplogs/test/temps/MaxTemperatureMapperTest.java uses unchecked or unsafe operations.
    [javac] Note: Recompile with -Xlint:unchecked for details.

jar:
      [jar] Building jar: /u1/clusternet-working/apps/dooplogs/dooplogs.jar

BUILD SUCCESSFUL
Total time: 3 seconds
```

The generated "dooplogs.jar" is the jar containing all the MapReduce drivers implemented. 

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ jar -tfv dooplogs.jar 
     0 Fri Dec 31 13:33:36 PST 2010 META-INF/
   106 Fri Dec 31 13:33:34 PST 2010 META-INF/MANIFEST.MF
     0 Fri Dec 31 13:33:36 PST 2010 index/
     0 Fri Dec 31 13:33:36 PST 2010 temps/
     0 Fri Dec 31 13:33:36 PST 2010 tfidf/
   605 Fri Dec 31 13:33:36 PST 2010 index/AllTests.class
  4400 Fri Dec 31 13:33:36 PST 2010 index/LineIndexMapper.class
  2540 Fri Dec 31 13:33:36 PST 2010 index/LineIndexReducer.class
  1948 Fri Dec 31 13:33:36 PST 2010 index/LineIndexer.class
  3265 Fri Dec 31 13:33:36 PST 2010 index/MapperTest.class
  2556 Fri Dec 31 13:33:36 PST 2010 index/ReducerTest.class
  2156 Fri Dec 31 13:33:36 PST 2010 temps/MaxTemperatureMapper.class
  1511 Fri Dec 31 13:33:36 PST 2010 temps/MaxTemperatureMapperTest.class
   731 Fri Dec 31 13:33:36 PST 2010 tfidf/AllTests.class
  1414 Fri Dec 31 13:33:36 PST 2010 tfidf/BetterStringTokenizerTest.class
  2452 Fri Dec 31 13:33:36 PST 2010 tfidf/WordCountsForDocsMapperTest.class
  2705 Fri Dec 31 13:33:36 PST 2010 tfidf/WordCountsForDocsReducerTest.class
  2518 Fri Dec 31 13:33:36 PST 2010 tfidf/WordCountsInDocuments$WordCountsForDocsMapper.class
  3581 Fri Dec 31 13:33:36 PST 2010 tfidf/WordCountsInDocuments$WordCountsForDocsReducer.class
  2262 Fri Dec 31 13:33:36 PST 2010 tfidf/WordCountsInDocuments.class
  3752 Fri Dec 31 13:33:36 PST 2010 tfidf/WordFreqMapperTest.class
  2985 Fri Dec 31 13:33:36 PST 2010 tfidf/WordFreqReducerTest.class
  4603 Fri Dec 31 13:33:36 PST 2010 tfidf/WordFrequenceInDocument$WordFrequenceInDocMapper.class
  2540 Fri Dec 31 13:33:36 PST 2010 tfidf/WordFrequenceInDocument$WordFrequenceInDocReducer.class
  2281 Fri Dec 31 13:33:36 PST 2010 tfidf/WordFrequenceInDocument.class
  2458 Fri Dec 31 13:33:36 PST 2010 tfidf/WordInCorpusTFIDFMapperTest.class
  2688 Fri Dec 31 13:33:36 PST 2010 tfidf/WordInCorpusTFIDFReducerTest.class
  2542 Fri Dec 31 13:33:36 PST 2010 tfidf/WordsInCorpusTFIDF$WordsInCorpusTFIDFMapper.class
  4586 Fri Dec 31 13:33:36 PST 2010 tfidf/WordsInCorpusTFIDF$WordsInCorpusTFIDFReducer.class
  5122 Fri Dec 31 13:33:36 PST 2010 tfidf/WordsInCorpusTFIDF.class
```

## Submitting the TF-IDF MapReduce job to Hadoop 

Before executing the hadoop application, make sure the hadoop cluster is up and running:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ jps
6948 TaskTracker
6312 NameNode
6494 DataNode
18226 Jps
6766 JobTracker
6683 SecondaryNameNode
```

It does not hurt to verify if there are errors in the logs located at the "runtime/logs" directory (the hadoop installation directory). In any case, just compile the project using ant to generate the "jar" artifact. 

Finally, you can verify if the processes are running in the appropriate Hadoop ports: 50030, 50070, and so on.

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ netstat -plten | grep java
(Not all processes could be identified, non-owned process info
 will not be shown, you would have to be root to see it all.)
tcp        0      0 0.0.0.0:55825           0.0.0.0:*               LISTEN      1001       91130       6494/java       
tcp        0      0 127.0.0.1:60725         0.0.0.0:*               LISTEN      1001       92311       6948/java       
tcp        0      0 0.0.0.0:50070           0.0.0.0:*               LISTEN      1001       91591       6312/java       
tcp        0      0 0.0.0.0:40793           0.0.0.0:*               LISTEN      1001       91722       6766/java       
tcp        0      0 0.0.0.0:50010           0.0.0.0:*               LISTEN      1001       92150       6494/java       
tcp        0      0 0.0.0.0:50075           0.0.0.0:*               LISTEN      1001       92192       6494/java       
tcp        0      0 0.0.0.0:50432           0.0.0.0:*               LISTEN      1001       90820       6312/java       
tcp        0      0 0.0.0.0:50020           0.0.0.0:*               LISTEN      1001       92318       6494/java       
tcp        0      0 192.168.48.4:54310      0.0.0.0:*               LISTEN      1001       91004       6312/java       
tcp        0      0 192.168.48.4:54311      0.0.0.0:*               LISTEN      1001       91885       6766/java       
tcp        0      0 0.0.0.0:50090           0.0.0.0:*               LISTEN      1001       92152       6683/java       
tcp        0      0 0.0.0.0:55051           0.0.0.0:*               LISTEN      1001       91589       6683/java       
tcp        0      0 0.0.0.0:50060           0.0.0.0:*               LISTEN      1001       92186       6948/java       
tcp        0      0 0.0.0.0:50030           0.0.0.0:*               LISTEN      1001       92157       6766/java
```

### Running in the Cluster 

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ /u1/clusternet-working/runtime/bin/hadoop jar dooplogs.jar tfidf.WordsInCorpusTFIDF books tfidf-result
```

The command "hadoop jar" requires a jar to be executed. Since the current directory contains the "dooplogs.jar", we just provide the name. Then, comes the name of the complete name of the class include the package, or tfidf.WordsInCorpusTFIDF. The following last parameters are passed as the HDFS directories where the input is located and the name of the output directory where the result will be placed.

Running the same job in the cluster, we would see a shorter output in the terminal. While the command is executed, you can go to the Hadoop MapReduce Web UI at http://localhost:50030/:

```
hadoop@puppet-master:/u1/clusternet/apps/dooplogs$ /u1/clusternet/runtime/bin/hadoop jar dooplogs.jar tfidf.WordsInCorpusTFIDF books tfidf-result
10/12/31 15:19:00 INFO input.FileInputFormat: Total input paths to process : 10
10/12/31 15:19:00 INFO mapred.JobClient: Running job: job_201012310820_0001
10/12/31 15:19:01 INFO mapred.JobClient:  map 0% reduce 0%
10/12/31 15:19:25 INFO mapred.JobClient:  map 20% reduce 0%
10/12/31 15:19:40 INFO mapred.JobClient:  map 39% reduce 6%
10/12/31 15:19:45 INFO mapred.JobClient:  map 40% reduce 6%
10/12/31 15:19:54 INFO mapred.JobClient:  map 40% reduce 13%
10/12/31 15:20:00 INFO mapred.JobClient:  map 60% reduce 13%
10/12/31 15:20:09 INFO mapred.JobClient:  map 60% reduce 20%
10/12/31 15:20:12 INFO mapred.JobClient:  map 80% reduce 20%
10/12/31 15:20:21 INFO mapred.JobClient:  map 80% reduce 26%
10/12/31 15:20:24 INFO mapred.JobClient:  map 100% reduce 26%
10/12/31 15:20:39 INFO mapred.JobClient:  map 100% reduce 100%
10/12/31 15:20:41 INFO mapred.JobClient: Job complete: job_201012310820_0001
10/12/31 15:20:41 INFO mapred.JobClient: Counters: 22
10/12/31 15:20:41 INFO mapred.JobClient:   Job Counters 
10/12/31 15:20:41 INFO mapred.JobClient:     Launched reduce tasks=1
10/12/31 15:20:41 INFO mapred.JobClient:     SLOTS_MILLIS_MAPS=139896
10/12/31 15:20:41 INFO mapred.JobClient:     Total time spent by all reduces waiting after reserving slots (ms)=0
10/12/31 15:20:41 INFO mapred.JobClient:     Total time spent by all maps waiting after reserving slots (ms)=0
10/12/31 15:20:41 INFO mapred.JobClient:     Launched map tasks=10
10/12/31 15:20:41 INFO mapred.JobClient:     Data-local map tasks=10
10/12/31 15:20:41 INFO mapred.JobClient:     SLOTS_MILLIS_REDUCES=71195
10/12/31 15:20:41 INFO mapred.JobClient:   FileSystemCounters
10/12/31 15:20:41 INFO mapred.JobClient:     FILE_BYTES_READ=117654522
10/12/31 15:20:41 INFO mapred.JobClient:     HDFS_BYTES_READ=17564801
10/12/31 15:20:41 INFO mapred.JobClient:     FILE_BYTES_WRITTEN=190804480
10/12/31 15:20:41 INFO mapred.JobClient:     HDFS_BYTES_WRITTEN=4715550
10/12/31 15:20:41 INFO mapred.JobClient:   Map-Reduce Framework
10/12/31 15:20:41 INFO mapred.JobClient:     Reduce input groups=135349
10/12/31 15:20:41 INFO mapred.JobClient:     Combine output records=0
10/12/31 15:20:41 INFO mapred.JobClient:     Map input records=373881
10/12/31 15:20:41 INFO mapred.JobClient:     Reduce shuffle bytes=70086536
10/12/31 15:20:41 INFO mapred.JobClient:     Reduce output records=135349
10/12/31 15:20:41 INFO mapred.JobClient:     Spilled Records=4899461
10/12/31 15:20:41 INFO mapred.JobClient:     Map output bytes=69370630
10/12/31 15:20:41 INFO mapred.JobClient:     Combine input records=0
10/12/31 15:20:41 INFO mapred.JobClient:     Map output records=1889474
10/12/31 15:20:41 INFO mapred.JobClient:     SPLIT_RAW_BYTES=1355
10/12/31 15:20:41 INFO mapred.JobClient:     Reduce input records=1889474
10/12/31 15:20:41 INFO input.FileInputFormat: Total input paths to process : 1
10/12/31 15:20:41 INFO mapred.JobClient: Running job: job_201012310820_0002
10/12/31 15:20:42 INFO mapred.JobClient:  map 0% reduce 0%
10/12/31 15:20:53 INFO mapred.JobClient:  map 100% reduce 0%
10/12/31 15:21:08 INFO mapred.JobClient:  map 100% reduce 100%
10/12/31 15:21:10 INFO mapred.JobClient: Job complete: job_201012310820_0002
10/12/31 15:21:10 INFO mapred.JobClient: Counters: 22
10/12/31 15:21:10 INFO mapred.JobClient:   Job Counters 
10/12/31 15:21:10 INFO mapred.JobClient:     Launched reduce tasks=1
10/12/31 15:21:10 INFO mapred.JobClient:     SLOTS_MILLIS_MAPS=8562
10/12/31 15:21:10 INFO mapred.JobClient:     Total time spent by all reduces waiting after reserving slots (ms)=0
10/12/31 15:21:10 INFO mapred.JobClient:     Total time spent by all maps waiting after reserving slots (ms)=0
10/12/31 15:21:10 INFO mapred.JobClient:     Launched map tasks=1
10/12/31 15:21:10 INFO mapred.JobClient:     Data-local map tasks=1
10/12/31 15:21:10 INFO mapred.JobClient:     SLOTS_MILLIS_REDUCES=12250
10/12/31 15:21:10 INFO mapred.JobClient:   FileSystemCounters
10/12/31 15:21:10 INFO mapred.JobClient:     FILE_BYTES_READ=4986254
10/12/31 15:21:10 INFO mapred.JobClient:     HDFS_BYTES_READ=4715678
10/12/31 15:21:10 INFO mapred.JobClient:     FILE_BYTES_WRITTEN=9972540
10/12/31 15:21:10 INFO mapred.JobClient:     HDFS_BYTES_WRITTEN=5632889
10/12/31 15:21:10 INFO mapred.JobClient:   Map-Reduce Framework
10/12/31 15:21:10 INFO mapred.JobClient:     Reduce input groups=10
10/12/31 15:21:10 INFO mapred.JobClient:     Combine output records=0
10/12/31 15:21:10 INFO mapred.JobClient:     Map input records=135349
10/12/31 15:21:10 INFO mapred.JobClient:     Reduce shuffle bytes=0
10/12/31 15:21:10 INFO mapred.JobClient:     Reduce output records=135349
10/12/31 15:21:10 INFO mapred.JobClient:     Spilled Records=270698
10/12/31 15:21:10 INFO mapred.JobClient:     Map output bytes=4715550
10/12/31 15:21:10 INFO mapred.JobClient:     Combine input records=0
10/12/31 15:21:10 INFO mapred.JobClient:     Map output records=135349
10/12/31 15:21:10 INFO mapred.JobClient:     SPLIT_RAW_BYTES=128
10/12/31 15:21:10 INFO mapred.JobClient:     Reduce input records=135349
10/12/31 15:21:11 INFO input.FileInputFormat: Total input paths to process : 1
10/12/31 15:21:11 INFO mapred.JobClient: Running job: job_201012310820_0003
10/12/31 15:21:12 INFO mapred.JobClient:  map 0% reduce 0%
10/12/31 15:21:24 INFO mapred.JobClient:  map 100% reduce 0%
10/12/31 15:21:39 INFO mapred.JobClient:  map 100% reduce 82%
10/12/31 15:21:45 INFO mapred.JobClient:  map 100% reduce 100%
10/12/31 15:21:47 INFO mapred.JobClient: Job complete: job_201012310820_0003
10/12/31 15:21:47 INFO mapred.JobClient: Counters: 22
10/12/31 15:21:47 INFO mapred.JobClient:   Job Counters 
10/12/31 15:21:47 INFO mapred.JobClient:     Launched reduce tasks=1
10/12/31 15:21:47 INFO mapred.JobClient:     SLOTS_MILLIS_MAPS=8646
10/12/31 15:21:47 INFO mapred.JobClient:     Total time spent by all reduces waiting after reserving slots (ms)=0
10/12/31 15:21:47 INFO mapred.JobClient:     Total time spent by all maps waiting after reserving slots (ms)=0
10/12/31 15:21:47 INFO mapred.JobClient:     Launched map tasks=1
10/12/31 15:21:47 INFO mapred.JobClient:     Data-local map tasks=1
10/12/31 15:21:47 INFO mapred.JobClient:     SLOTS_MILLIS_REDUCES=18595
10/12/31 15:21:47 INFO mapred.JobClient:   FileSystemCounters
10/12/31 15:21:47 INFO mapred.JobClient:     FILE_BYTES_READ=5903593
10/12/31 15:21:47 INFO mapred.JobClient:     HDFS_BYTES_READ=5633019
10/12/31 15:21:47 INFO mapred.JobClient:     FILE_BYTES_WRITTEN=11807218
10/12/31 15:21:47 INFO mapred.JobClient:     HDFS_BYTES_WRITTEN=8483347
10/12/31 15:21:47 INFO mapred.JobClient:   Map-Reduce Framework
10/12/31 15:21:47 INFO mapred.JobClient:     Reduce input groups=57420
10/12/31 15:21:47 INFO mapred.JobClient:     Combine output records=0
10/12/31 15:21:47 INFO mapred.JobClient:     Map input records=135349
10/12/31 15:21:47 INFO mapred.JobClient:     Reduce shuffle bytes=5903593
10/12/31 15:21:47 INFO mapred.JobClient:     Reduce output records=135349
10/12/31 15:21:47 INFO mapred.JobClient:     Spilled Records=270698
10/12/31 15:21:47 INFO mapred.JobClient:     Map output bytes=5632889
10/12/31 15:21:47 INFO mapred.JobClient:     Combine input records=0
10/12/31 15:21:47 INFO mapred.JobClient:     Map output records=135349
10/12/31 15:21:47 INFO mapred.JobClient:     SPLIT_RAW_BYTES=130
10/12/31 15:21:47 INFO mapred.JobClient:     Reduce input records=135349
```

The JOB ID is "job_201012310820_0001" and is useful to look for problems in the logs. Although the first job processed 373881 words, as "Map input records=373881", the output was 135349 terms, as "Reduce output records=135349". That means that 238532 terms were filtered as stopwords or irregular terms. For this reason, the second and third jobs identified by "job_201012310820_0002" and "job_201012310820_0003" respectively, maintained their map and reduce input and output records constant in 135349 as they don't filter records whatsoever.

### Running in the local file-system 

The command above will be executed by Hadoop following the configuration located at runtime/conf/core-site.xml. If you want to override the execution to use another location other than the one used in the main configuration, you can provide the optional parameter "-conf" with the path to the configuration. More information about this at [DebuggingJobsUsingEclipse debugging information on Eclipse] as it is also useful for debugging the execution of Hadoop using the Eclipse Debugger. The one below uses the local  file-system with the input of the books.

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ /u1/clusternet-working/runtime/bin/hadoop jar dooplogs.jar tfidf.WordsInCorpusTFIDF -conf 
/u1/clusternet-working/conf/hadoop-local.xml /tmp/books /tmp/tfidf-result
10/12/31 13:35:35 INFO jvm.JvmMetrics: Initializing JVM Metrics with processName=JobTracker, sessionId
10/12/31 13:35:35 INFO input.FileInputFormat: Total input paths to process : 10
10/12/31 13:35:36 INFO mapred.JobClient: Running job: job_local_0001
10/12/31 13:35:36 INFO mapred.MapTask: io.sort.mb = 100
```

The contents of the directory "/tmp/books" consist of the ascii-based books in txt format. They are provided to the Hadoop during runtime.

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ ls -la /tmp/books/
total 17180
drwxr-xr-x  2 hadoop hadoop    4096 2010-12-31 08:23 .
drwxrwxrwt 28 root   root      4096 2010-12-31 13:40 ..
-rwxr-xr-x  1 hadoop hadoop  597586 2010-12-31 08:23 adventures-huckleberry-finn.txt
-rwxr-xr-x  1 hadoop hadoop  874598 2010-12-31 08:23 dracula-bram-stoker.txt
-rwxr-xr-x  1 hadoop hadoop 3322643 2010-12-31 08:23 les-liserables.txt
-rwxr-xr-x  1 hadoop hadoop  704139 2010-12-31 08:23 pride-prejudice.txt
-rwxr-xr-x  1 hadoop hadoop  590077 2010-12-31 08:23 the-adventures-sherlock-holmes.txt
-rwxr-xr-x  1 hadoop hadoop 4445256 2010-12-31 08:23 the-bible-old-new-testments.txt
-rwxr-xr-x  1 hadoop hadoop 2685984 2010-12-31 08:23 the-count-of-monte-cristo.txt
-rwxr-xr-x  1 hadoop hadoop 1423801 2010-12-31 08:23 the-notebooks-leonardo-da-vinci.txt
-rwxr-xr-x  1 hadoop hadoop 1346250 2010-12-31 08:23 the-three-musketeers.txt
-rwxr-xr-x  1 hadoop hadoop 1573112 2010-12-31 08:23 ulisses.txt
```

### Results of the execution 

As described above, the execution of the Job will trigger 2 other jobs. Each of them will create the directories described above. Let's see the result running Hadoop in the cluster:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ /u1/clusternet-working/runtime/bin/hadoop fs -ls 
Found 4 items
drwxr-xr-x   - hadoop supergroup          0 2010-12-31 15:20 /user/hadoop/1-word-freq
drwxr-xr-x   - hadoop supergroup          0 2010-12-31 15:21 /user/hadoop/2-word-counts
drwxr-xr-x   - hadoop supergroup          0 2010-12-31 15:08 /user/hadoop/books
drwxr-xr-x   - hadoop supergroup          0 2010-12-31 15:21 /user/hadoop/tfidf-result
```

The output is similar when running the command using the local file-system. They will output their results after their execution. Considering the input above the first input, the second input will be located at "1-word-freq", where the results are placed in the artifact "part-r-00000". Along with it, Hadoop created files related to the synchronization of its execution such as the CRC checksum of the data replicated in the cluster. Let's see the list of artifacts resulting from the first job:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ ls -la 1-word-freq/
total 4656
drwxr-xr-x  2 hadoop hadoop    4096 2010-12-31 13:35 .
drwxrwxrwx 11 hadoop hadoop    4096 2010-12-31 13:35 ..
-rwxrwxrwx  1 hadoop hadoop 4715550 2010-12-31 13:35 part-r-00000
-rw-r--r--  1 hadoop hadoop   36852 2010-12-31 13:35 .part-r-00000.crc
-rwxrwxrwx  1 hadoop hadoop       0 2010-12-31 13:35 _SUCCESS
-rw-r--r--  1 hadoop hadoop       8 2010-12-31 13:35 ._SUCCESS.crc
```

What we are interested about is the output of the results of the job. They are located in the "parts" artifact. Let's take a look at the first step:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ cat 1-word-freq/part-r-00000 | more
aaron@the-bible-old-new-testments.txt	350
aaron@the-count-of-monte-cristo.txt	1
aaron@ulisses.txt	2
aaronites@the-bible-old-new-testments.txt	2
abacho@the-notebooks-leonardo-da-vinci.txt	1
aback@dracula-bram-stoker.txt	1
aback@les-liserables.txt	2
```

As expected, we have the term frequency of each word in each document. Let's check if any of the stop words appeared in the result: "about" is a stopword defined above in the first mapper class:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ grep "^about@" 1-word-freq/part-r-00000

```

As expected, there aren't any occurrences of the term "about". We can count how many documents contain the term "mouse" and validate it:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ grep "^mouse@" 1-word-freq/part-r-00000 | wc -l
6
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ grep "^mouse@" 1-word-freq/part-r-00000 
mouse@adventures-huckleberry-finn.txt	1
mouse@les-liserables.txt	14
mouse@the-bible-old-new-testments.txt	2
mouse@the-count-of-monte-cristo.txt	1
mouse@the-three-musketeers.txt	1
mouse@ulisses.txt	3
```

Following this execution, we can verify the second step that counts the total terms for each document. Let's take a look at the same term "mouse".

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ grep "^mouse@" 2-word-counts/part-r-00000 
mouse@adventures-huckleberry-finn.txt	1/68340
mouse@les-liserables.txt	14/355147
mouse@the-bible-old-new-testments.txt	2/474670
mouse@the-count-of-monte-cristo.txt	1/290696
mouse@the-three-musketeers.txt	1/144967
mouse@ulisses.txt	3/174695
```

As expected, the total number of terms in a give document is repeated for each entry of the result. A more popular word "house" appears with more frequency in all documents in the corpus:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ grep "^house@" 2-word-counts/part-r-00000 | wc -l
10
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ grep "^house@" 2-word-counts/part-r-00000 
house@adventures-huckleberry-finn.txt	93/68340
house@dracula-bram-stoker.txt	133/97525
house@les-liserables.txt	449/355147
house@pride-prejudice.txt	107/79600
house@the-adventures-sherlock-holmes.txt	123/64821
house@the-bible-old-new-testments.txt	2024/474670
house@the-count-of-monte-cristo.txt	522/290696
house@the-notebooks-leonardo-da-vinci.txt	38/139013
house@the-three-musketeers.txt	108/144967
house@ulisses.txt	171/174695
```

Convinced that we have what we need to calculate the TF-IDF, the last job will provide the calculation we want. As described in the class implementation, the total number of documents is not calculated using the Jobs, but using the trick of counting the number of documents a priori from the file-system. This is passed as a job configuration property  "numberOfDocsInCorpus" provided to the Job. The execution of the Job produces the weights, also described as "scores" for the tf-idf of each term in the output directory with [0,1] chosen during the job submission:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ grep "^mouse@" /tmp/tfidf-result/part-r-00000 
mouse@adventures-huckleberry-finn.txt	[6/10 , 1/68340 , 0.00000325]
mouse@the-bible-old-new-testments.txt	[6/10 , 2/474670 , 0.00000093]
mouse@ulisses.txt	[6/10 , 3/174695 , 0.00000381]
mouse@the-three-musketeers.txt	[6/10 , 1/144967 , 0.00000153]
mouse@the-count-of-monte-cristo.txt	[6/10 , 1/290696 , 0.00000076]
mouse@les-liserables.txt	[6/10 , 14/355147 , 0.00000875]
```

Note that the output contains the name of the term in a given document, and then the values of the calculation: the document frequency, the term frequency and the TF-IDF of the term in that document. As described above, rarer terms must have higher values as it is the case of the term "mouse" in the document "les-liserables.txt" when compared to the same term in the document "the-three-musketeers.txt".