import { createWriteStream } from "node:fs";
import { mkdir, readFile, rename, stat } from "node:fs/promises";
import { dirname } from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

const DATASET_URL =
  "https://huggingface.co/datasets/xiaowu0162/longmemeval-cleaned/resolve/main/longmemeval_s_cleaned.json";

export type Turn = {
  readonly role: "user" | "assistant";
  readonly content: string;
  readonly has_answer?: boolean;
};

/** One LongMemEval question with the chat history that answers it. */
export type Question = {
  readonly question_id: string;
  readonly question_type: string;
  readonly question: string;
  readonly answer: string | number;
  readonly question_date: string;
  readonly haystack_dates: readonly string[];
  readonly haystack_session_ids: readonly string[];
  readonly haystack_sessions: readonly (readonly Turn[])[];
  readonly answer_session_ids: readonly string[];
};

const download = async (path: string): Promise<void> => {
  const response = await fetch(DATASET_URL);

  if (!response.ok || response.body === null) {
    throw new Error(`downloading LongMemEval failed: HTTP ${response.status}`);
  }

  await mkdir(dirname(path), { recursive: true });
  await pipeline(Readable.fromWeb(response.body), createWriteStream(`${path}.part`));
  await rename(`${path}.part`, path);
};

/** Questions whose answer isn't in the history have no right message to find. */
const isAnswerable = (question: Question): boolean => !question.question_id.endsWith("_abs");

/** Takes the same number of questions of each type, in the order of their ids. */
export const sample = (questions: readonly Question[], count: number): Question[] => {
  const byType = [
    ...Map.groupBy(
      questions.toSorted((a, b) => a.question_id.localeCompare(b.question_id)),
      (question) => question.question_type,
    ).values(),
  ];

  const picked: Question[] = [];

  for (let round = 0; picked.length < Math.min(count, questions.length); round += 1) {
    picked.push(...byType.flatMap((group) => group.slice(round, round + 1)));
  }

  return picked.slice(0, count);
};

export const loadQuestions = async (path: string, count: number): Promise<Question[]> => {
  if (!Number.isSafeInteger(count) || count < 1) {
    throw new Error("--questions must be a whole number above 0");
  }

  const exists = await stat(path).then(
    () => true,
    () => false,
  );

  if (!exists) {
    console.error(`downloading LongMemEval-S to ${path}`);
    await download(path);
  }

  const all = JSON.parse(await readFile(path, "utf8")) as Question[];

  return sample(all.filter(isAnswerable), count);
};

/** `2023/05/20 (Sat) 02:21` */
export const parseDate = (date: string): Date => {
  const match = /^(\d{4})\/(\d{2})\/(\d{2}) \(\w+\) (\d{2}):(\d{2})$/u.exec(date);

  if (match === null) {
    throw new Error(`unexpected LongMemEval date: ${date}`);
  }

  const [, year, month, day, hour, minute] = match;

  return new Date(`${year}-${month}-${day}T${hour}:${minute}:00Z`);
};
