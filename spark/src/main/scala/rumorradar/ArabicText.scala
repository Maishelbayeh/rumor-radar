package rumorradar

import java.text.Normalizer

import org.apache.spark.sql.Column
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions._

/** Arabic text normalization, written with built-in Spark functions (no UDF -> Spark can optimize it).
  * The SAME function is applied to incoming posts (Q1) and to the AraFacts claims (LSH model),
  * so that "أعلنت الصحة" and "اعلنت الصحه" end up as the same words.
  *
  * Example:  "عاجل: أعلنت وزارة الصحّة… https://t.co/x @user #كورونا"
  *       ->  "عاجل اعلنت وزاره الصحه كورونا"
  */
object ArabicText {

  /** Unicode NFKC: turns "presentation forms" (ﺳﻴﺪﺓ, U+FE70-U+FEFF, look Arabic but are different code points)
    * into normal letters (سيدة). Found in AraFacts claim MIS_2160. Spark 3.4 has no built-in for this -> small UDF. */
  val nfkc: UserDefinedFunction = udf { s: String =>
    if (s == null) null else Normalizer.normalize(s, Normalizer.Form.NFKC)
  }

  def normalize(c: Column): Column = {
    var t = lower(nfkc(c))                                               // NFKC, then Latin letters (PUBG -> pubg)
    t = translate(t, "٠١٢٣٤٥٦٧٨٩", "0123456789")                         // Arabic-Indic digits: ١٠٠ -> 100
    t = regexp_replace(t, "https?://\\S+|www\\.\\S+", " ")               // links
    t = regexp_replace(t, "@\\w+", " ")                                  // @mentions
    t = regexp_replace(t, "[\\u064B-\\u0652\\u0670]", "")                // tashkeel (harakat): الصّحّة -> الصحة
    t = regexp_replace(t, "\\u0640", "")                                 // tatweel: كـــورونا -> كورونا
    t = regexp_replace(t, "[أإآٱ]", "ا")                                  // alef forms -> ا
    t = regexp_replace(t, "ة", "ه")                                      // taa marbuta -> ه
    t = regexp_replace(t, "ى", "ي")                                      // alef maqsura -> ي
    t = regexp_replace(t, "[ؤ]", "و")
    t = regexp_replace(t, "[ئ]", "ي")
    t = regexp_replace(t, "[^\\u0621-\\u064A0-9a-z\\s]", " ")            // keep Arabic letters, digits, latin; drop emoji, #, punctuation
    t = regexp_replace(t, "([\\u0621-\\u064A])\\1{2,}", "$1")             // كوروووونا -> كورونا (Arabic letters only, so 2000 stays 2000)
    trim(regexp_replace(t, "\\s+", " "))                                 // one space between words
  }
}
