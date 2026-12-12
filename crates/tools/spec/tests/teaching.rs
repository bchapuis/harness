//! A product's page introduces its words a few at a time, each where it is
//! first met.
//!
//! A failure names the word and the section. Either the word is used before
//! the sentence that defines it, so the sentence moves up or the earlier
//! prose says it another way, or a section defines more words than a reader
//! takes in at once, so it is split.

use spec::figures::PRODUCTS;
use spec::teaching::Section;
use spec::teaching::WORDS;
use spec::teaching::defined;
use spec::teaching::sections;
use spec::teaching::uses;

/// A word in bold is defined there, and a reader has not met it before: no
/// earlier section uses it, and its own section does not use it before the
/// span that defines it. Two things are apart: a heading, which names what
/// its section is about, and the opening of the word's own view, which is
/// the view's map and names what its parts go on to define. A word is in
/// bold once.
#[test]
fn a_word_in_bold_is_first_met_where_it_is_defined() {
    let mut wrong = Vec::new();
    for (product, _) in PRODUCTS {
        let sections = sections(product);
        assert!(!sections.is_empty(), "{product}'s page has no section");
        for (index, section) in sections.iter().enumerate() {
            let map = |earlier: &&Section| earlier.opening && earlier.view == section.view;
            let read = sections[..index].iter().filter(|earlier| !map(earlier));
            let read: Vec<&Section> = read.collect();
            for (at, word) in defined(&section.prose) {
                if let Some(earlier) = read.iter().find(|earlier| uses(&earlier.prose, word)) {
                    wrong.push(format!(
                        "{product}: {word:?} is defined in {:?}, and {:?} uses it",
                        section.title, earlier.title
                    ));
                } else if uses(&section.prose[..at], word) {
                    wrong.push(format!(
                        "{product}: {:?} uses {word:?} before it defines it",
                        section.title
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// A section defines few words, so a reader takes them in before the next.
#[test]
fn a_section_defines_few_words() {
    let mut wrong = Vec::new();
    for (product, _) in PRODUCTS {
        for section in sections(product) {
            let words = defined(&section.prose).len();
            if words > WORDS {
                wrong.push(format!(
                    "{product}: {:?} defines {words} words, and a section defines at most {WORDS}",
                    section.title
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}
