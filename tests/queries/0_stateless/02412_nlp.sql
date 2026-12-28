-- Tags: no-fasttest

SET allow_experimental_nlp_functions = 1;

SELECT lemmatize('en', 'wolves');
SELECT lemmatize('en', 'dogs');
SELECT lemmatize('en', 'looking');
SELECT lemmatize('en', 'took');
SELECT lemmatize('en', 'imported');
SELECT lemmatize('en', 'tokenized');
SELECT lemmatize('en', 'flown');

WITH '繁體中文是使用於臺灣、香港與澳門的主要書寫形式，這段文字用來測試語言辨識是否正確。' AS text
SELECT detectLanguage(text), mapKeys(detectLanguageMixed(text));

WITH '简体中文是中国大陆、新加坡和马来西亚使用的主要书写形式，这段文字用来测试语言识别是否正确。' AS simplified, '繁體中文是使用於臺灣、香港與澳門的主要書寫形式，這段文字用來測試語言辨識是否正確。' AS traditional, detectLanguageMixed(concat(simplified, traditional)) AS m SELECT mapKeys(m), m['zh'];
