Lemmatization models embedded into the binary and used by the `lemmatize` function.

`en.bin` is the English LemmaGen model `en.bin` of lemmagen3, taken unmodified from
https://github.com/vpodpecan/lemmagen3/blob/96917183e2ae3ac3eb207df6091b6871a51904a0/src/lemmagen3/models/en.bin
(SHA-256 `7320a49f7e6eb02a38c8c3d820c63b7e94a3a69449dfe73e920c9da47891910d`).
It is byte-identical to the model `lem-me-en.bin` of the original LemmaGen distribution, see
https://github.com/ClickHouse/lemmagen-c/blob/59537bdcf57bbed17913292cb4502d15657231f1/data/about.txt

LemmaGen: Matjaž Juršič, Igor Mozetič, Tomaž Erjavec, Nada Lavrač,
"LemmaGen: Multilingual Lemmatisation with Induced Ripple-Down Rules",
Journal of Universal Computer Science, 16(9), 2010.

lemmagen3: Vid Podpečan, https://github.com/vpodpecan/lemmagen3

The model is induced from the English lexicon of "MULTEXT-East free lexicons 4.0", Jožef Stefan Institute,
http://hdl.handle.net/11356/1041, by Tomaž Erjavec, Ştefan Bruda, Ivan Derzhanski, Ludmila Dimitrova,
Radovan Garabík, Peter Holozan, Nancy Ide, Heiki-Jaan Kaalep, Natalia Kotsyba, Csaba Oravecz, Vladimír Petkevič,
Greg Priest-Dorman, Igor Shevchenko, Kiril Simov, Lydia Sinapova, Han Steenwijk, Laszlo Tihanyi, Dan Tufiş,
Jean Véronis. The lexicons are released under the Creative Commons Attribution-ShareAlike 4.0 International
License (CC BY-SA 4.0).

As stated in the License section of the lemmagen3 README, the models for languages other than Farsi, Macedonian,
Polish and Russian, including English, are released under the Creative Commons Attribution-ShareAlike 4.0
International License (CC BY-SA 4.0): https://creativecommons.org/licenses/by-sa/4.0/
