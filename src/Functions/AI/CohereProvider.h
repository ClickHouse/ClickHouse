#pragma once

#include <Functions/AI/IAIProvider.h>

#include <Poco/URI.h>

namespace DB
{

/** Cohere Rerank API
  * https://docs.cohere.com/reference/rerank
  *
  * Rerank request (`model` is required):
  *   POST /v2/rerank
  *   {"model": "rerank-v3.5", "query": "capital of France", "documents": ["Paris is the capital of France.", "Berlin is in Germany."]}
  *
  * Rerank response:
  *   {"results": [{"index": 0, "relevance_score": 0.98}, {"index": 1, "relevance_score": 0.01}],
  *    "id": "...",
  *    "meta": {"api_version": {"version": "2"}, "billed_units": {"search_units": 1}}}
  *
  * Cohere bills reranking in `search_units`, which are reported in the `AIRerankUnits` profile event
  * (they are not used for quota tracking). `meta.billed_units` may also carry `input_tokens` and
  * `output_tokens` (as Cohere's other APIs do), which are fed to the token quota tracker. This lets a
  * Cohere-compatible endpoint that bills by tokens be used with the token limits.
  *
  * The v1 endpoint (`/v1/rerank`) accepts the same request and returns the same fields, so it works too.
  *
  * `results` is sorted by descending `relevance_score` and holds one entry per document (`top_n` is never
  * sent). `index` is the document's position in the request's `documents` array.
  */
class CohereProvider : public IAIProvider
{
public:
    CohereProvider(const String & endpoint, std::string_view api_key_, HTTPHeaderEntries custom_headers_ = {});

    [[nodiscard]] HTTPHeaderEntries getHeaders() const override;

    [[nodiscard]] bool supportsRerank() const override { return true; }
    void rerank(const AIRerankRequest & ai_rerank_request, const ConnectionTimeouts & timeouts, AIRerankResponse & response) override;

private:
    const SecretString api_key;
    const Poco::URI uri;
};

}
